"""本物のサーバーで記録した履歴を、今のコードでもう一度なぞるテスト。

Temporal はワーカーが再起動すると、履歴を最初から再生して「どこまで進んでいたか」を取り戻す。
そのため、動いている途中のワークフローがあるときにコードの流れを変えると、再生が食い違って止まる。
このテストは、その食い違い（非決定性エラー）をデプロイ前に見つけるためのもの。

履歴の作り方: temporal workflow show -w <ID> -o json > tests/testdata/approved_order_history.json
"""

from pathlib import Path

from temporalio.client import WorkflowHistory
from temporalio.worker import Replayer

from order_py.workflows import OrderWorkflow

HISTORY = Path(__file__).parent / "testdata" / "approved_order_history.json"


async def test_replay_recorded_history() -> None:
    history = WorkflowHistory.from_json("hist-py", HISTORY.read_text())
    await Replayer(workflows=[OrderWorkflow]).replay_workflow(history)
