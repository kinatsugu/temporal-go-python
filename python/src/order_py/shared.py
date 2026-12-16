"""Go版と共通の名前と、やりとりするデータの形。

ここを変えるときは go/order/types.go も変える。
フィールド名はGo側のJSONタグ（snake_case）と同じにしてある。
"""

from dataclasses import dataclass

TASK_QUEUE_GO = "orders-go"
TASK_QUEUE_PY = "orders-py"

WORKFLOW_NAME = "OrderWorkflow"
SIGNAL_APPROVE = "approve"
QUERY_STATUS = "status"

# この金額（円）以上の注文は、人の承認を待つ。
APPROVAL_THRESHOLD = 10_000
# 承認待ちの期限を指定しなかったときの既定値（秒）。
DEFAULT_APPROVAL_TIMEOUT_SECONDS = 24 * 60 * 60

# 決済が「カードが使えない」で失敗したときのエラーの種類。リトライしない。
ERR_TYPE_PAYMENT_DECLINED = "PaymentDeclined"
# 注文の中身がおかしいときのエラーの種類。リトライしない。
ERR_TYPE_INVALID_ORDER = "InvalidOrder"

# 注文の状態。query "status" で外から読める。
STATUS_RECEIVED = "RECEIVED"
STATUS_RESERVING = "RESERVING"
STATUS_WAITING_APPROVAL = "WAITING_APPROVAL"
STATUS_CHARGING = "CHARGING"
STATUS_SHIPPING = "SHIPPING"
STATUS_COMPLETED = "COMPLETED"
STATUS_CANCELLED = "CANCELLED"


@dataclass
class Item:
    sku: str
    qty: int


@dataclass
class Order:
    """ワークフローへの入力。"""

    id: str
    items: list[Item]
    amount: int  # 円
    # 決済の振る舞いを切り替える値: "ok" / "flaky"（2回失敗してから成功）/ "declined"（必ず断られる）
    card: str = "ok"
    # 承認待ちの期限（秒）。0なら DEFAULT_APPROVAL_TIMEOUT_SECONDS。
    approval_timeout_seconds: int = 0
    # 決済だけ別のタスクキューで動かしたいときに指定する（例: "orders-go" でGoに任せる）。
    payment_task_queue: str = ""


@dataclass
class Approval:
    """signal "approve" で送る中身。"""

    approved: bool
    by: str


@dataclass
class PaymentReceipt:
    payment_id: str
    charged_by: str  # "go" か "python"。どちらの言語で決済したかが分かる。
    attempt: int  # 何回目の試行で成功したか


@dataclass
class Result:
    status: str
    reason: str = ""
    tracking_id: str = ""
    charged_by: str = ""
    payment_attempt: int = 0


def sample_order(order_id: str, amount: int = 3000, card: str = "ok") -> Order:
    return Order(id=order_id, items=[Item(sku="BOOK-001", qty=1)], amount=amount, card=card)
