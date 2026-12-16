package order

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
)

// Inventory は在庫システムの代わりをする、メモリ上の小さな表です。
// 本物ならDBや外部APIを呼ぶところです。
type Inventory struct {
	mu       sync.Mutex
	reserved map[string]bool
}

func NewInventory() *Inventory {
	return &Inventory{reserved: map[string]bool{}}
}

// IsReserved は、その注文の在庫が確保されたままかを返します（テストで使う）。
func (inv *Inventory) IsReserved(orderID string) bool {
	inv.mu.Lock()
	defer inv.mu.Unlock()
	return inv.reserved[orderID]
}

// Activities は外の世界とやりとりする処理の集まりです。
// アクティビティは失敗してもよく、Temporalがリトライしてくれます。
type Activities struct {
	Inventory *Inventory
	// 発送にかかる時間のまね。デモで「処理の途中で落とす」ために使う。
	ShipDelay time.Duration
}

// ReserveInventory は在庫を確保します。
func (a *Activities) ReserveInventory(ctx context.Context, o Order) error {
	for _, it := range o.Items {
		if it.Qty <= 0 {
			return temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("数量が不正です: %s=%d", it.SKU, it.Qty), ErrTypeInvalidOrder, nil)
		}
	}
	a.Inventory.mu.Lock()
	a.Inventory.reserved[o.ID] = true
	a.Inventory.mu.Unlock()
	activity.GetLogger(ctx).Info("在庫を確保しました", "order", o.ID)
	return nil
}

// ReleaseInventory は確保した在庫を戻します（サガの「取り消し」役）。
// 何度呼ばれても結果が同じになるように書いておく（冪等）。
func (a *Activities) ReleaseInventory(ctx context.Context, o Order) error {
	a.Inventory.mu.Lock()
	delete(a.Inventory.reserved, o.ID)
	a.Inventory.mu.Unlock()
	activity.GetLogger(ctx).Info("在庫を戻しました", "order", o.ID)
	return nil
}

// ChargePayment は決済します。Card の値で、成功・一時的な失敗・断られる、を切り替えます。
func (a *Activities) ChargePayment(ctx context.Context, o Order) (PaymentReceipt, error) {
	attempt := int(activity.GetInfo(ctx).Attempt) // 1から数える
	switch o.Card {
	case "declined":
		// 何度やっても同じ結果になる失敗は、リトライしないエラーにする。
		return PaymentReceipt{}, temporal.NewNonRetryableApplicationError(
			"カードが使えません", ErrTypePaymentDeclined, nil)
	case "flaky":
		if attempt < 3 {
			// ふつうの error を返すと、リトライポリシーに従って自動で再実行される。
			return PaymentReceipt{}, errors.New("決済サービスが応答しません（一時的なエラー）")
		}
	}
	activity.GetLogger(ctx).Info("決済しました", "order", o.ID, "attempt", attempt)
	return PaymentReceipt{PaymentID: "PAY-" + o.ID, ChargedBy: "go", Attempt: attempt}, nil
}

// ShipOrder は発送して、追跡番号を返します。
func (a *Activities) ShipOrder(ctx context.Context, o Order) (string, error) {
	if a.ShipDelay > 0 {
		select {
		case <-time.After(a.ShipDelay):
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	activity.GetLogger(ctx).Info("発送しました", "order", o.ID)
	return "TRK-" + o.ID, nil
}
