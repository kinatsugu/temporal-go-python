import uuid
from datetime import timedelta

import pytest
from temporalio.client import WorkflowFailureError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from order_py.activities import Inventory, OrderActivities
from order_py.shared import (
    ERR_TYPE_INVALID_ORDER,
    STATUS_CANCELLED,
    STATUS_COMPLETED,
    STATUS_WAITING_APPROVAL,
    Approval,
    Order,
    Result,
    sample_order,
)
from order_py.workflows import OrderWorkflow


class Harness:
    """テストごとに別のタスクキューでワーカーを立てる。"""

    def __init__(self, env: WorkflowEnvironment) -> None:
        self.env = env
        self.inventory = Inventory()
        self.task_queue = f"test-{uuid.uuid4()}"

    def worker(self) -> Worker:
        acts = OrderActivities(self.inventory)
        return Worker(
            self.env.client,
            task_queue=self.task_queue,
            workflows=[OrderWorkflow],
            activities=acts.all(),
        )

    async def run(self, order: Order) -> Result:
        async with self.worker():
            return await self.env.client.execute_workflow(
                OrderWorkflow.run, order, id=order.id, task_queue=self.task_queue
            )


@pytest.fixture
def h(env: WorkflowEnvironment) -> Harness:
    return Harness(env)


def uid(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"


async def test_completes_small_order(h: Harness) -> None:
    oid = uid("o-1")
    res = await h.run(sample_order(oid))

    assert res.status == STATUS_COMPLETED
    assert res.tracking_id == f"TRK-{oid}"
    assert res.charged_by == "python"
    assert res.payment_attempt == 1
    assert h.inventory.is_reserved(oid)


async def test_retries_flaky_payment(h: Harness) -> None:
    res = await h.run(sample_order(uid("o-2"), card="flaky"))

    assert res.status == STATUS_COMPLETED
    assert res.payment_attempt == 3, "2回失敗して3回目で成功するはず"


async def test_declined_payment_releases_inventory(h: Harness) -> None:
    oid = uid("o-3")
    res = await h.run(sample_order(oid, card="declined"))

    assert res.status == STATUS_CANCELLED
    assert res.reason == "決済が断られました"
    assert not h.inventory.is_reserved(oid), "在庫は戻されているはず"


async def test_invalid_order_fails_without_retry(h: Harness) -> None:
    order = sample_order(uid("o-4"))
    order.items[0].qty = 0
    with pytest.raises(WorkflowFailureError) as exc:
        await h.run(order)
    assert ERR_TYPE_INVALID_ORDER in str(exc.value.cause.cause)


async def test_big_order_waits_for_approval(h: Harness) -> None:
    order = sample_order(uid("o-5"), amount=50_000)
    async with h.worker():
        handle = await h.env.client.start_workflow(
            OrderWorkflow.run, order, id=order.id, task_queue=h.task_queue
        )
        await h.env.sleep(timedelta(hours=1))  # テスト用サーバーの時計を1時間進める
        assert await handle.query(OrderWorkflow.status) == STATUS_WAITING_APPROVAL

        await handle.signal(OrderWorkflow.approve, Approval(approved=True, by="manager"))
        res = await handle.result()
    assert res.status == STATUS_COMPLETED


async def test_big_order_rejected(h: Harness) -> None:
    order = sample_order(uid("o-6"), amount=50_000)
    async with h.worker():
        handle = await h.env.client.start_workflow(
            OrderWorkflow.run, order, id=order.id, task_queue=h.task_queue
        )
        await handle.signal(OrderWorkflow.approve, Approval(approved=False, by="manager"))
        res = await handle.result()
    assert res.status == STATUS_CANCELLED
    assert res.reason == "承認されませんでした: manager"
    assert not h.inventory.is_reserved(order.id)


async def test_big_order_cancelled_after_approval_timeout(h: Harness) -> None:
    order = sample_order(uid("o-7"), amount=50_000)
    start = await h.env.get_current_time()

    res = await h.run(order)  # 承認は来ない
    assert res.status == STATUS_CANCELLED
    assert res.reason == "承認の期限が切れました"
    assert not h.inventory.is_reserved(order.id)
    # テスト用サーバーの時計は24時間進んだが、実際にはすぐ終わっている。
    assert await h.env.get_current_time() - start >= timedelta(hours=24)
