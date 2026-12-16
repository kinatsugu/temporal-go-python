"""外の世界とやりとりする処理（アクティビティ）。失敗してもよく、Temporalがリトライしてくれる。"""

import asyncio

from temporalio import activity
from temporalio.exceptions import ApplicationError

from order_py.shared import (
    ERR_TYPE_INVALID_ORDER,
    ERR_TYPE_PAYMENT_DECLINED,
    Order,
    PaymentReceipt,
)


class Inventory:
    """在庫システムの代わりをする、メモリ上の小さな表。本物ならDBや外部APIを呼ぶところ。"""

    def __init__(self) -> None:
        self._reserved: set[str] = set()

    def is_reserved(self, order_id: str) -> bool:
        return order_id in self._reserved


class OrderActivities:
    # name= をGo版のメソッド名と同じにしておくと、どちらの言語からでも呼べる。

    def __init__(self, inventory: Inventory, ship_delay: float = 0.0) -> None:
        self.inventory = inventory
        self.ship_delay = ship_delay  # 発送にかかる時間のまね（秒）

    @activity.defn(name="ReserveInventory")
    async def reserve_inventory(self, order: Order) -> None:
        for item in order.items:
            if item.qty <= 0:
                raise ApplicationError(
                    f"数量が不正です: {item.sku}={item.qty}",
                    type=ERR_TYPE_INVALID_ORDER,
                    non_retryable=True,
                )
        self.inventory._reserved.add(order.id)
        activity.logger.info("在庫を確保しました order=%s", order.id)

    @activity.defn(name="ReleaseInventory")
    async def release_inventory(self, order: Order) -> None:
        # 何度呼ばれても結果が同じになるように書いておく（冪等）。
        self.inventory._reserved.discard(order.id)
        activity.logger.info("在庫を戻しました order=%s", order.id)

    @activity.defn(name="ChargePayment")
    async def charge_payment(self, order: Order) -> PaymentReceipt:
        attempt = activity.info().attempt  # 1から数える
        if order.card == "declined":
            # 何度やっても同じ結果になる失敗は、リトライしないエラーにする。
            raise ApplicationError(
                "カードが使えません", type=ERR_TYPE_PAYMENT_DECLINED, non_retryable=True
            )
        if order.card == "flaky" and attempt < 3:
            # ふつうの例外を投げると、リトライポリシーに従って自動で再実行される。
            raise RuntimeError("決済サービスが応答しません（一時的なエラー）")
        activity.logger.info("決済しました order=%s attempt=%d", order.id, attempt)
        return PaymentReceipt(payment_id=f"PAY-{order.id}", charged_by="python", attempt=attempt)

    @activity.defn(name="ShipOrder")
    async def ship_order(self, order: Order) -> str:
        if self.ship_delay > 0:
            await asyncio.sleep(self.ship_delay)
        activity.logger.info("発送しました order=%s", order.id)
        return f"TRK-{order.id}"

    def all(self) -> list:
        """ワーカーに登録するアクティビティの一覧。"""
        return [
            self.reserve_inventory,
            self.release_inventory,
            self.charge_payment,
            self.ship_order,
        ]
