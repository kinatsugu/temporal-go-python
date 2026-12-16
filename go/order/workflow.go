package order

import (
	"errors"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// OrderWorkflow は注文を最後まで処理するワークフローです。
//
//	在庫確保 → （高額なら）承認待ち → 決済 → 発送
//
// 決済や承認でつまずいたら、確保した在庫を戻して CANCELLED で終わります（サガ）。
//
// ワークフローの中では「毎回同じ結果になること（決定性）」が必要です。
// time.Now() や rand、goroutine は使わず、workflow.Now / workflow.NewTimer / workflow.Go を使います。
// 外とのやりとりはすべてアクティビティに任せます。
func OrderWorkflow(ctx workflow.Context, o Order) (Result, error) {
	status := StatusReceived
	if err := workflow.SetQueryHandler(ctx, QueryStatus, func() (string, error) {
		return status, nil
	}); err != nil {
		return Result{}, err
	}

	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2,
			MaximumInterval:    10 * time.Second,
			MaximumAttempts:    5,
		},
	})
	var a *Activities // メソッドの名前だけを使う。中身は呼ばれない。

	// 1. 在庫確保
	status = StatusReserving
	if err := workflow.ExecuteActivity(ctx, a.ReserveInventory, o).Get(ctx, nil); err != nil {
		return Result{}, err
	}

	// ここから先で失敗したら、在庫を戻してから終える。
	cancel := func(reason string) (Result, error) {
		// ワークフロー自体が取り消されても後片付けは走らせたいので、切り離したコンテキストを使う。
		dctx, _ := workflow.NewDisconnectedContext(ctx)
		if err := workflow.ExecuteActivity(dctx, a.ReleaseInventory, o).Get(dctx, nil); err != nil {
			return Result{}, err
		}
		status = StatusCancelled
		return Result{Status: StatusCancelled, Reason: reason}, nil
	}

	// 2. 高額なら承認を待つ。期限までに来なければ取り消す。
	if o.Amount >= ApprovalThreshold {
		status = StatusWaitingApproval
		timeout := time.Duration(o.ApprovalTimeoutSeconds) * time.Second
		if timeout <= 0 {
			timeout = DefaultApprovalTimeoutSeconds * time.Second
		}

		var approval Approval
		timedOut := false
		timerCtx, cancelTimer := workflow.WithCancel(ctx)
		sel := workflow.NewSelector(ctx)
		sel.AddReceive(workflow.GetSignalChannel(ctx, SignalApprove), func(c workflow.ReceiveChannel, _ bool) {
			c.Receive(ctx, &approval)
		})
		sel.AddFuture(workflow.NewTimer(timerCtx, timeout), func(workflow.Future) {
			timedOut = true
		})
		sel.Select(ctx) // シグナルかタイマー、先に来た方だけを受け取る
		cancelTimer()

		if timedOut {
			return cancel("承認の期限が切れました")
		}
		if !approval.Approved {
			return cancel("承認されませんでした: " + approval.By)
		}
	}

	// 3. 決済。PaymentTaskQueue を指定すると、別のワーカー（別の言語でもよい）が実行する。
	status = StatusCharging
	payCtx := ctx
	if o.PaymentTaskQueue != "" {
		payCtx = workflow.WithTaskQueue(ctx, o.PaymentTaskQueue)
	}
	var receipt PaymentReceipt
	if err := workflow.ExecuteActivity(payCtx, a.ChargePayment, o).Get(ctx, &receipt); err != nil {
		var appErr *temporal.ApplicationError
		if errors.As(err, &appErr) && appErr.Type() == ErrTypePaymentDeclined {
			return cancel("決済が断られました")
		}
		return cancel("決済に失敗しました: " + err.Error())
	}

	// 4. 発送
	status = StatusShipping
	var trackingID string
	if err := workflow.ExecuteActivity(ctx, a.ShipOrder, o).Get(ctx, &trackingID); err != nil {
		return Result{}, err
	}

	status = StatusCompleted
	return Result{
		Status:         StatusCompleted,
		TrackingID:     trackingID,
		ChargedBy:      receipt.ChargedBy,
		PaymentAttempt: receipt.Attempt,
	}, nil
}
