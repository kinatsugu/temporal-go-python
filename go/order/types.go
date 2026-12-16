// Package order は、注文処理ワークフローとそのアクティビティをまとめたパッケージです。
// Python版（python/src/order_py）と同じ名前・同じJSONの形にそろえているので、
// GoのワークフローからPythonのアクティビティを呼ぶこともできます。
package order

// 両言語で共通の名前。ここを変えるときは python/src/order_py/shared.py も変える。
const (
	TaskQueueGo = "orders-go"
	TaskQueuePy = "orders-py"

	WorkflowName  = "OrderWorkflow"
	SignalApprove = "approve"
	QueryStatus   = "status"

	// この金額（円）以上の注文は、人の承認を待つ。
	ApprovalThreshold = 10000
	// 承認待ちの期限を指定しなかったときの既定値（秒）。
	DefaultApprovalTimeoutSeconds = 24 * 60 * 60

	// 決済が「カードが使えない」で失敗したときのエラーの種類。リトライしない。
	ErrTypePaymentDeclined = "PaymentDeclined"
	// 注文の中身がおかしいときのエラーの種類。リトライしない。
	ErrTypeInvalidOrder = "InvalidOrder"
)

// 注文の状態。query "status" で外から読める。
const (
	StatusReceived        = "RECEIVED"
	StatusReserving       = "RESERVING"
	StatusWaitingApproval = "WAITING_APPROVAL"
	StatusCharging        = "CHARGING"
	StatusShipping        = "SHIPPING"
	StatusCompleted       = "COMPLETED"
	StatusCancelled       = "CANCELLED"
)

// Item は注文の1行です。
type Item struct {
	SKU string `json:"sku"`
	Qty int    `json:"qty"`
}

// Order はワークフローへの入力です。
type Order struct {
	ID     string `json:"id"`
	Items  []Item `json:"items"`
	Amount int    `json:"amount"` // 円
	// 決済の振る舞いを切り替えるための値: "ok" / "flaky"（2回失敗してから成功）/ "declined"（必ず断られる）
	Card string `json:"card"`
	// 承認待ちの期限（秒）。0なら DefaultApprovalTimeoutSeconds。
	ApprovalTimeoutSeconds int `json:"approval_timeout_seconds"`
	// 決済だけ別のタスクキューで動かしたいときに指定する（例: "orders-py" でPythonに任せる）。
	PaymentTaskQueue string `json:"payment_task_queue"`
}

// Approval は signal "approve" で送る中身です。
type Approval struct {
	Approved bool   `json:"approved"`
	By       string `json:"by"`
}

// PaymentReceipt は決済アクティビティの戻り値です。
type PaymentReceipt struct {
	PaymentID string `json:"payment_id"`
	ChargedBy string `json:"charged_by"` // "go" か "python"。どちらの言語で決済したかが分かる。
	Attempt   int    `json:"attempt"`    // 何回目の試行で成功したか
}

// Result はワークフローの結果です。
type Result struct {
	Status         string `json:"status"`
	Reason         string `json:"reason"`
	TrackingID     string `json:"tracking_id"`
	ChargedBy      string `json:"charged_by"`
	PaymentAttempt int    `json:"payment_attempt"`
}
