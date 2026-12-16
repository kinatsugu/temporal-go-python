"""注文ワークフローを1つ開始して、結果をJSONで表示する。

uv run python -m order_py.starter --id o-1 --amount 3000
uv run python -m order_py.starter --id o-3 --amount 3000 --payment-queue orders-go  # 決済だけGoに任せる
uv run python -m order_py.starter --id o-4 --amount 50000 --no-wait               # 承認待ちのまま終わる
"""

import argparse
import asyncio
import dataclasses
import json
import os
import sys

from temporalio.client import Client

from order_py.shared import TASK_QUEUE_PY, Item, Order
from order_py.workflows import OrderWorkflow


async def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--id", default="order-1", help="注文ID（ワークフローIDにも使う）")
    p.add_argument("--amount", type=int, default=3000, help="金額（円）")
    p.add_argument("--card", default="ok", choices=["ok", "flaky", "declined"])
    p.add_argument("--approval-timeout", type=int, default=0, help="承認待ちの期限（秒）")
    p.add_argument("--payment-queue", default="", help="決済だけ別のタスクキューで動かす")
    p.add_argument("--task-queue", default=TASK_QUEUE_PY, help="ワークフローを動かすタスクキュー")
    p.add_argument("--wait", action=argparse.BooleanOptionalAction, default=True)
    args = p.parse_args()

    client = await Client.connect(os.environ.get("TEMPORAL_ADDRESS", "localhost:7233"))
    order = Order(
        id=args.id,
        items=[Item(sku="BOOK-001", qty=1)],
        amount=args.amount,
        card=args.card,
        approval_timeout_seconds=args.approval_timeout,
        payment_task_queue=args.payment_queue,
    )
    handle = await client.start_workflow(
        OrderWorkflow.run, order, id=args.id, task_queue=args.task_queue
    )
    print(f"started workflow_id={handle.id} run_id={handle.result_run_id}", file=sys.stderr)
    if not args.wait:
        return
    result = await handle.result()
    print(json.dumps(dataclasses.asdict(result), ensure_ascii=False, separators=(",", ":")))


if __name__ == "__main__":
    asyncio.run(main())
