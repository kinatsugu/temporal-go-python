"""注文ワークフローとアクティビティを実行するPythonのワーカー。

uv run python -m order_py.worker                  # orders-py キューを受け持つ
uv run python -m order_py.worker --ship-delay 5   # 発送を遅くして、途中で止めるデモに使う
"""

import argparse
import asyncio
import logging
import os

from temporalio.client import Client
from temporalio.worker import Worker

from order_py.activities import Inventory, OrderActivities
from order_py.shared import TASK_QUEUE_PY
from order_py.workflows import OrderWorkflow


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--task-queue", default=TASK_QUEUE_PY, help="受け持つタスクキュー")
    parser.add_argument(
        "--ship-delay", type=float, default=0.0, help="発送にかかる時間のまね（秒）"
    )
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO)
    client = await Client.connect(os.environ.get("TEMPORAL_ADDRESS", "localhost:7233"))
    acts = OrderActivities(Inventory(), ship_delay=args.ship_delay)
    worker = Worker(
        client,
        task_queue=args.task_queue,
        workflows=[OrderWorkflow],
        activities=acts.all(),
    )
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
