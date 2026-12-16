package sfnorder

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sfn"
	sfntypes "github.com/aws/aws-sdk-go-v2/service/sfn/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/kinatsugu/temporal-go-python/go/order"
)

// taskMessage は、ステートマシンが SQS に置く仕事の中身です（order.asl.json の MessageBody）。
type taskMessage struct {
	Activity string      `json:"activity"`
	Order    order.Order `json:"order"`
	Attempt  int         `json:"attempt"` // $$.State.RetryCount。0から数える
	Token    string      `json:"token"`
}

// activityError は、ワーカーが SendTaskFailure で返すエラーです。
// Type はステートマシンの Retry / Catch の ErrorEquals と突き合わされます。
type activityError struct {
	Type    string
	Message string
}

func (e *activityError) Error() string { return e.Type + ": " + e.Message }

// Worker はタスク用キューから仕事を受け取り、結果をステートマシンに返します。
// Temporal 版の Activities と同じ振る舞いをまねします。
type Worker struct {
	Clients  Clients
	QueueURL string

	// CrashOn に入れたアクティビティは、最初の1回だけ「受け取ったまま返事をせずに落ちた」ことにする。
	// kill -9 の代わりです。返事がないので、可視性タイムアウトのあとに仕事がキューに戻ってくる。
	CrashOn map[string]bool
	// LoseDeleteOn に入れたアクティビティは、最初の1回だけ「結果は返したが、メッセージを消す前に落ちた」ことにする。
	LoseDeleteOn map[string]bool

	mu       sync.Mutex
	reserved map[string]bool
	calls    map[string]int // "注文ID/アクティビティ名" → 受け取った回数
}

// IsReserved は、その注文の在庫が確保されたままかを返します。
func (w *Worker) IsReserved(orderID string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.reserved[orderID]
}

// Calls は、その注文のアクティビティを受け取った回数を返します。
func (w *Worker) Calls(orderID, activity string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.calls[orderID+"/"+activity]
}

// Run は ctx が終わるまで、キューを見張って仕事を処理します。
func (w *Worker) Run(ctx context.Context) error {
	w.mu.Lock()
	if w.reserved == nil {
		w.reserved = map[string]bool{}
		w.calls = map[string]int{}
	}
	w.mu.Unlock()

	for ctx.Err() == nil {
		out, err := w.Clients.SQS.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
			QueueUrl:            aws.String(w.QueueURL),
			MaxNumberOfMessages: 10,
			WaitTimeSeconds:     1,
		})
		if err != nil {
			return stopped(ctx, err)
		}
		for _, m := range out.Messages {
			if err := w.handle(ctx, aws.ToString(m.Body)); err != nil {
				if errors.Is(err, errCrashed) || errors.Is(err, errLostDelete) {
					continue // メッセージを消さない。可視性タイムアウトのあとで、もう一度届く。
				}
				return stopped(ctx, err)
			}
			if _, err := w.Clients.SQS.DeleteMessage(ctx, &sqs.DeleteMessageInput{
				QueueUrl: aws.String(w.QueueURL), ReceiptHandle: m.ReceiptHandle,
			}); err != nil {
				return stopped(ctx, err)
			}
		}
	}
	return nil
}

var (
	errCrashed    = errors.New("crashed")
	errLostDelete = errors.New("lost delete")
)

// stopped は、ctx が止められたことによるエラーなら nil にします（ワーカーを止めただけなので）。
func stopped(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return nil
	}
	return err
}

func (w *Worker) handle(ctx context.Context, body string) error {
	var t taskMessage
	if err := json.Unmarshal([]byte(body), &t); err != nil {
		return fmt.Errorf("仕事の中身を読めません: %w", err)
	}

	w.mu.Lock()
	key := t.Order.ID + "/" + t.Activity
	w.calls[key]++
	crash := w.CrashOn[t.Activity] && w.calls[key] == 1
	loseDelete := w.LoseDeleteOn[t.Activity] && w.calls[key] == 1
	w.mu.Unlock()
	if crash {
		return errCrashed
	}

	result, actErr := w.run(t)
	if actErr != nil {
		_, err := w.Clients.SFN.SendTaskFailure(ctx, &sfn.SendTaskFailureInput{
			TaskToken: aws.String(t.Token), Error: aws.String(actErr.Type), Cause: aws.String(actErr.Message),
		})
		return ignoreFinishedTask(err)
	}
	out, err := json.Marshal(result)
	if err != nil {
		return err
	}
	_, err = w.Clients.SFN.SendTaskSuccess(ctx, &sfn.SendTaskSuccessInput{
		TaskToken: aws.String(t.Token), Output: aws.String(string(out)),
	})
	if err == nil && loseDelete {
		return errLostDelete
	}
	return ignoreFinishedTask(err)
}

// ignoreFinishedTask は「そのタスクはもう終わっている」というエラーを無視します。
//
// SQS は同じメッセージを2回以上届けることがあります（少なくとも1回は届ける、という保証）。
// たとえば結果を返したあと、メッセージを消す前にワーカーが落ちると、同じ仕事がもう一度届きます。
// そのときのトークンはもう使えないので、エラーを無視してメッセージを消せば十分です。
func ignoreFinishedTask(err error) error {
	var timedOut *sfntypes.TaskTimedOut
	var notExist *sfntypes.TaskDoesNotExist
	if errors.As(err, &timedOut) || errors.As(err, &notExist) {
		return nil
	}
	return err
}

// run はアクティビティの本体です。go/order/activities.go と同じ振る舞いにしています。
func (w *Worker) run(t taskMessage) (any, *activityError) {
	o := t.Order
	switch t.Activity {
	case "ReserveInventory":
		for _, it := range o.Items {
			if it.Qty <= 0 {
				return nil, &activityError{order.ErrTypeInvalidOrder, fmt.Sprintf("数量が不正です: %s=%d", it.SKU, it.Qty)}
			}
		}
		w.mu.Lock()
		w.reserved[o.ID] = true
		w.mu.Unlock()
		return map[string]any{}, nil

	case "ReleaseInventory":
		w.mu.Lock()
		delete(w.reserved, o.ID)
		w.mu.Unlock()
		return map[string]any{}, nil

	case "ChargePayment":
		attempt := t.Attempt + 1 // Temporal と同じく1から数える
		switch o.Card {
		case "declined":
			return nil, &activityError{order.ErrTypePaymentDeclined, "カードが使えません"}
		case "flaky":
			if attempt < 3 {
				return nil, &activityError{"PaymentUnavailable", "決済サービスが応答しません（一時的なエラー）"}
			}
		}
		return order.PaymentReceipt{PaymentID: "PAY-" + o.ID, ChargedBy: "go", Attempt: attempt}, nil

	case "ShipOrder":
		return "TRK-" + o.ID, nil
	}
	return nil, &activityError{"UnknownActivity", t.Activity}
}
