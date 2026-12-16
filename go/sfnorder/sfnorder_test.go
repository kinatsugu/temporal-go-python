package sfnorder

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sfn"
	sfntypes "github.com/aws/aws-sdk-go-v2/service/sfn/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/stretchr/testify/require"

	"github.com/kinatsugu/temporal-go-python/go/order"
)

// これらのテストは AWS Emulator を相手に動かします。
// AWS_ENDPOINT_URL が設定されていないとき（ふつうの go test）は飛ばします。
// 動かし方は README の「AWS Step Functions で同じ注文処理を組む」を見てください。

type env struct {
	c      Clients
	stack  Stack
	worker *Worker
	stop   context.CancelFunc
}

func setup(t *testing.T, crashOn ...string) *env {
	return setupWith(t, crashOn, nil)
}

func setupWith(t *testing.T, crashOn, loseDeleteOn []string) *env {
	t.Helper()
	if os.Getenv("AWS_ENDPOINT_URL") == "" {
		t.Skip("AWS_ENDPOINT_URL が未設定なので飛ばします（AWS Emulator を起動して設定すると動きます）")
	}
	ctx := context.Background()
	cfg, err := config.LoadDefaultConfig(ctx)
	require.NoError(t, err)
	c := NewClients(cfg)

	name := fmt.Sprintf("order-%d", time.Now().UnixNano())
	stack, err := Deploy(ctx, c, DeployOptions{Name: name, VisibilityTimeout: 2 * time.Second})
	require.NoError(t, err)

	w := &Worker{Clients: c, QueueURL: stack.TaskQueueURL, CrashOn: map[string]bool{}, LoseDeleteOn: map[string]bool{}}
	for _, a := range crashOn {
		w.CrashOn[a] = true
	}
	for _, a := range loseDeleteOn {
		w.LoseDeleteOn[a] = true
	}
	e := &env{c: c, stack: stack, worker: w}
	e.startWorker(t)
	t.Cleanup(func() { e.stop() })
	return e
}

func (e *env) startWorker(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := e.worker.Run(ctx); err != nil {
			t.Errorf("ワーカーが止まりました: %v", err)
		}
	}()
	e.stop = func() { cancel(); <-done }
}

func (e *env) run(t *testing.T, o order.Order) (order.Result, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	arn, err := Start(ctx, e.c, e.stack, o)
	require.NoError(t, err)
	r, err := Wait(ctx, e.c, arn)
	require.NoError(t, err)
	return r, arn
}

// count は履歴の中で、指定した種類のイベントがいくつあるかを数えます。
func (e *env) count(t *testing.T, arn string, typ sfntypes.HistoryEventType) int {
	t.Helper()
	events, err := History(context.Background(), e.c, arn)
	require.NoError(t, err)
	n := 0
	for _, ev := range events {
		if ev.Type == typ {
			n++
		}
	}
	return n
}

// approvalToken は承認用キューに届いた依頼を1つ受け取り、そのトークンを返します（人が画面を開くのに相当）。
func (e *env) approvalToken(t *testing.T, orderID string) string {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		out, err := e.c.SQS.ReceiveMessage(context.Background(), &sqs.ReceiveMessageInput{
			QueueUrl: aws.String(e.stack.ApprovalQueueURL), WaitTimeSeconds: 1,
		})
		require.NoError(t, err)
		for _, m := range out.Messages {
			var req struct {
				OrderID string `json:"order_id"`
				Token   string `json:"token"`
			}
			require.NoError(t, json.Unmarshal([]byte(aws.ToString(m.Body)), &req))
			_, err := e.c.SQS.DeleteMessage(context.Background(), &sqs.DeleteMessageInput{
				QueueUrl: aws.String(e.stack.ApprovalQueueURL), ReceiptHandle: m.ReceiptHandle,
			})
			require.NoError(t, err)
			if req.OrderID == orderID {
				return req.Token
			}
		}
	}
	t.Fatalf("承認の依頼が届きません: %s", orderID)
	return ""
}

func items() []order.Item { return []order.Item{{SKU: "apple", Qty: 1}} }

func TestSmallOrderCompletes(t *testing.T) {
	e := setup(t)
	r, _ := e.run(t, order.Order{ID: "small", Items: items(), Amount: 3000, Card: "ok"})
	require.Equal(t, order.StatusCompleted, r.Status)
	require.Equal(t, "TRK-small", r.TrackingID)
	require.Equal(t, 1, r.PaymentAttempt)
	require.True(t, e.worker.IsReserved("small"))
}

// 決済が2回失敗しても、ステートマシンの Retry だけで3回目に成功する。
func TestFlakyPaymentIsRetried(t *testing.T) {
	e := setup(t)
	r, arn := e.run(t, order.Order{ID: "flaky", Items: items(), Amount: 3000, Card: "flaky"})
	require.Equal(t, order.StatusCompleted, r.Status)
	require.Equal(t, 3, r.PaymentAttempt)
	require.Equal(t, 3, e.worker.Calls("flaky", "ChargePayment"))
	require.Equal(t, 2, e.count(t, arn, sfntypes.HistoryEventTypeTaskFailed))
}

// 「カードが使えない」はリトライせず、在庫を戻して取り消す（サガ）。
func TestDeclinedPaymentReleasesInventory(t *testing.T) {
	e := setup(t)
	r, _ := e.run(t, order.Order{ID: "declined", Items: items(), Amount: 3000, Card: "declined"})
	require.Equal(t, order.StatusCancelled, r.Status)
	require.Equal(t, "決済が断られました", r.Reason)
	require.Equal(t, 1, e.worker.Calls("declined", "ChargePayment"))
	require.Equal(t, 1, e.worker.Calls("declined", "ReleaseInventory"))
	require.False(t, e.worker.IsReserved("declined"))
}

// 数量がおかしい注文は、リトライせずに実行ごと失敗する。
func TestInvalidOrderFails(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	arn, err := Start(ctx, e.c, e.stack, order.Order{ID: "invalid", Items: []order.Item{{SKU: "apple", Qty: 0}}, Amount: 3000, Card: "ok"})
	require.NoError(t, err)
	_, err = Wait(ctx, e.c, arn)
	require.ErrorIs(t, err, ErrExecutionFailed)
	require.ErrorContains(t, err, order.ErrTypeInvalidOrder)
	require.Equal(t, 1, e.worker.Calls("invalid", "ReserveInventory"))
}

// 高額の注文は承認を待つ。ワーカーを止めている間に承認しても、再開すると最後まで進む。
func TestApprovalWhileWorkerIsDown(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	arn, err := Start(ctx, e.c, e.stack, order.Order{ID: "big", Items: items(), Amount: 50000, Card: "ok"})
	require.NoError(t, err)

	token := e.approvalToken(t, "big")
	e.stop() // ワーカーを止める
	_, err = e.c.SFN.SendTaskSuccess(ctx, &sfn.SendTaskSuccessInput{
		TaskToken: aws.String(token), Output: aws.String(`{"approved":true,"by":"manager"}`),
	})
	require.NoError(t, err)

	time.Sleep(2 * time.Second)
	d, err := e.c.SFN.DescribeExecution(ctx, &sfn.DescribeExecutionInput{ExecutionArn: aws.String(arn)})
	require.NoError(t, err)
	require.Equal(t, sfntypes.ExecutionStatusRunning, d.Status, "ワーカーがいないので、決済の仕事はキューで待っている")

	e.startWorker(t) // 再開
	wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	r, err := Wait(wctx, e.c, arn)
	require.NoError(t, err)
	require.Equal(t, order.StatusCompleted, r.Status)
}

func TestApprovalRejected(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	arn, err := Start(ctx, e.c, e.stack, order.Order{ID: "rejected", Items: items(), Amount: 50000, Card: "ok"})
	require.NoError(t, err)
	token := e.approvalToken(t, "rejected")
	_, err = e.c.SFN.SendTaskSuccess(ctx, &sfn.SendTaskSuccessInput{
		TaskToken: aws.String(token), Output: aws.String(`{"approved":false,"by":"manager"}`),
	})
	require.NoError(t, err)
	r, err := Wait(ctx, e.c, arn)
	require.NoError(t, err)
	require.Equal(t, order.StatusCancelled, r.Status)
	require.Equal(t, "承認されませんでした: manager", r.Reason)
	require.False(t, e.worker.IsReserved("rejected"))
}

// 承認の期限が切れたら、在庫を戻して取り消す。
func TestApprovalTimesOut(t *testing.T) {
	e := setup(t)
	r, _ := e.run(t, order.Order{ID: "expired", Items: items(), Amount: 50000, Card: "ok", ApprovalTimeoutSeconds: 2})
	require.Equal(t, order.StatusCancelled, r.Status)
	require.Equal(t, "承認の期限が切れました", r.Reason)
	require.False(t, e.worker.IsReserved("expired"))
}

// 発送の仕事を受け取ったワーカーが、返事をしないまま落ちた。
// 可視性タイムアウトのあとで仕事がキューに戻り、もう一度受け取って最後まで進む。
func TestWorkerCrashDuringShipping(t *testing.T) {
	e := setup(t, "ShipOrder")
	r, arn := e.run(t, order.Order{ID: "crash", Items: items(), Amount: 3000, Card: "ok"})
	require.Equal(t, order.StatusCompleted, r.Status)
	require.Equal(t, 1, e.worker.Calls("crash", "ReserveInventory"))
	require.Equal(t, 1, e.worker.Calls("crash", "ChargePayment"))
	require.Equal(t, 2, e.worker.Calls("crash", "ShipOrder"))
	require.Equal(t, 0, e.count(t, arn, sfntypes.HistoryEventTypeTaskFailed), "ステートマシンから見ると失敗はなく、待っていただけ")
}

// 決済の結果を返したあと、メッセージを消す前にワーカーが落ちた。
// 同じ仕事がもう一度届くが、そのトークンはもう使えないので、2回目の結果は捨てられる。
// ステートマシンは決済を1回分しか記録しない。ただしワーカーの処理は2回走るので、
// 本物の決済なら注文IDで「2回目は何もしない」ようにしておく必要がある。
func TestDuplicateDeliveryAfterReply(t *testing.T) {
	e := setupWith(t, nil, []string{"ChargePayment"})
	r, arn := e.run(t, order.Order{ID: "dup", Items: items(), Amount: 3000, Card: "ok"})
	require.Equal(t, order.StatusCompleted, r.Status)
	require.Equal(t, 1, r.PaymentAttempt)
	require.Equal(t, 1, e.count(t, arn, sfntypes.HistoryEventTypeTaskSucceeded)-2, "決済の成功は1回だけ記録される（在庫確保と発送の2回を引く）")

	// 可視性タイムアウト（2秒）のあとで、同じ決済の仕事がもう一度届く。
	require.Eventually(t, func() bool { return e.worker.Calls("dup", "ChargePayment") == 2 }, 10*time.Second, 100*time.Millisecond)
}
