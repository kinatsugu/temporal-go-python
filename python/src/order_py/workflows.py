"""注文を最後まで処理するワークフロー。

    在庫確保 → （高額なら）承認待ち → 決済 → 発送

決済や承認でつまずいたら、確保した在庫を戻して CANCELLED で終わる（サガ）。

ワークフローの中では「毎回同じ結果になること（決定性）」が必要。
datetime.now() や random、普通のスレッドは使わず、workflow.now() / workflow.sleep() などを使う。
Python SDK はワークフローをサンドボックスで動かし、うっかり使うとエラーで教えてくれる。
"""

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError

# アクティビティのモジュールは、サンドボックスの外から持ち込む（毎回読み込み直さない）。
with workflow.unsafe.imports_passed_through():
    from order_py.activities import OrderActivities
    from order_py.shared import (
        APPROVAL_THRESHOLD,
        DEFAULT_APPROVAL_TIMEOUT_SECONDS,
        ERR_TYPE_PAYMENT_DECLINED,
        QUERY_STATUS,
        SIGNAL_APPROVE,
        STATUS_CANCELLED,
        STATUS_CHARGING,
        STATUS_COMPLETED,
        STATUS_RECEIVED,
        STATUS_RESERVING,
        STATUS_SHIPPING,
        STATUS_WAITING_APPROVAL,
        WORKFLOW_NAME,
        Approval,
        Order,
        Result,
    )

ACTIVITY_TIMEOUT = timedelta(seconds=10)
RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=1),
    backoff_coefficient=2,
    maximum_interval=timedelta(seconds=10),
    maximum_attempts=5,
)


@workflow.defn(name=WORKFLOW_NAME)
class OrderWorkflow:
    def __init__(self) -> None:
        self._status = STATUS_RECEIVED
        self._approval: Approval | None = None

    @workflow.signal(name=SIGNAL_APPROVE)
    def approve(self, approval: Approval) -> None:
        self._approval = approval

    @workflow.query(name=QUERY_STATUS)
    def status(self) -> str:
        return self._status

    @workflow.run
    async def run(self, order: Order) -> Result:
        # 1. 在庫確保
        self._status = STATUS_RESERVING
        await workflow.execute_activity_method(
            OrderActivities.reserve_inventory,
            order,
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            retry_policy=RETRY,
        )

        # 2. 高額なら承認を待つ。期限までに来なければ取り消す。
        if order.amount >= APPROVAL_THRESHOLD:
            self._status = STATUS_WAITING_APPROVAL
            timeout = order.approval_timeout_seconds or DEFAULT_APPROVAL_TIMEOUT_SECONDS
            try:
                await workflow.wait_condition(
                    lambda: self._approval is not None, timeout=timedelta(seconds=timeout)
                )
            except TimeoutError:
                return await self._cancel(order, "承認の期限が切れました")
            assert self._approval is not None
            if not self._approval.approved:
                return await self._cancel(order, f"承認されませんでした: {self._approval.by}")

        # 3. 決済。payment_task_queue を指定すると、別のワーカー（別の言語でもよい）が実行する。
        self._status = STATUS_CHARGING
        try:
            receipt = await workflow.execute_activity_method(
                OrderActivities.charge_payment,
                order,
                task_queue=order.payment_task_queue or None,
                start_to_close_timeout=ACTIVITY_TIMEOUT,
                retry_policy=RETRY,
            )
        except ActivityError as err:
            cause = err.cause
            if isinstance(cause, ApplicationError) and cause.type == ERR_TYPE_PAYMENT_DECLINED:
                return await self._cancel(order, "決済が断られました")
            return await self._cancel(order, f"決済に失敗しました: {err}")

        # 4. 発送
        self._status = STATUS_SHIPPING
        tracking_id = await workflow.execute_activity_method(
            OrderActivities.ship_order,
            order,
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            retry_policy=RETRY,
        )

        self._status = STATUS_COMPLETED
        return Result(
            status=STATUS_COMPLETED,
            tracking_id=tracking_id,
            charged_by=receipt.charged_by,
            payment_attempt=receipt.attempt,
        )

    async def _cancel(self, order: Order, reason: str) -> Result:
        """確保した在庫を戻して、CANCELLED で終える。"""
        await workflow.execute_activity_method(
            OrderActivities.release_inventory,
            order,
            start_to_close_timeout=ACTIVITY_TIMEOUT,
            retry_policy=RETRY,
        )
        self._status = STATUS_CANCELLED
        return Result(status=STATUS_CANCELLED, reason=reason)
