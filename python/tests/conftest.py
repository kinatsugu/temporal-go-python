import os
from collections.abc import AsyncIterator

import pytest_asyncio
from temporalio.testing import WorkflowEnvironment


@pytest_asyncio.fixture(scope="session")
async def env() -> AsyncIterator[WorkflowEnvironment]:
    """時間を早送りできるテスト用サーバー。初回はバイナリを自動でダウンロードする。

    ダウンロードできない環境では TEMPORAL_TEST_SERVER_PATH にバイナリの場所を指定する。
    """
    path = os.environ.get("TEMPORAL_TEST_SERVER_PATH")
    async with await WorkflowEnvironment.start_time_skipping(test_server_existing_path=path) as e:
        yield e
