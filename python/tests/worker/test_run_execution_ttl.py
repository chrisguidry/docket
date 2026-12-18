"""Worker.run and `docket worker` set how long a finished task's state lasts."""

from datetime import timedelta
from uuid import uuid4

import pytest
from typer.testing import CliRunner

from docket import Docket, Worker
from docket.cli import app


async def finish() -> None:
    pass


tasks = [finish]


async def test_run_keeps_finished_state_for_the_execution_ttl() -> None:
    url = f"memory://{uuid4()}"
    async with Docket(name="run-execution-ttl", url=url) as docket:
        execution = await docket.add(finish, key="kept")()

        await Worker.run(
            docket_name=docket.name,
            url=url,
            tasks=[f"{__name__}:tasks"],
            schedule_automatic_tasks=False,
            until_finished=True,
            execution_ttl=timedelta(seconds=30),
        )

        async with docket.redis() as redis:
            ttl = await redis.ttl(execution._redis_key)  # pyright: ignore[reportPrivateUsage]
        assert 0 < ttl <= 30


async def test_run_with_zero_execution_ttl_deletes_finished_state() -> None:
    url = f"memory://{uuid4()}"
    async with Docket(name="run-execution-ttl", url=url) as docket:
        execution = await docket.add(finish, key="deleted")()

        await Worker.run(
            docket_name=docket.name,
            url=url,
            tasks=[f"{__name__}:tasks"],
            schedule_automatic_tasks=False,
            until_finished=True,
            execution_ttl=timedelta(0),
        )

        async with docket.redis() as redis:
            assert not await redis.exists(execution._redis_key)  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize(
    "args, env, expected",
    [
        ([], {}, timedelta(minutes=15)),
        (["--execution-ttl", "90"], {}, timedelta(seconds=90)),
        (["--execution-ttl", "0"], {}, timedelta(0)),
        ([], {"DOCKET_EXECUTION_TTL": "2m"}, timedelta(minutes=2)),
    ],
)
def test_worker_command_passes_the_execution_ttl(
    monkeypatch: pytest.MonkeyPatch,
    args: list[str],
    env: dict[str, str],
    expected: timedelta,
) -> None:
    passed: dict[str, object] = {}

    class RecordingWorker:
        @staticmethod
        async def run(**kwargs: object) -> None:
            passed.update(kwargs)

    monkeypatch.setattr("docket.cli.Worker", RecordingWorker)
    monkeypatch.delenv("DOCKET_EXECUTION_TTL", raising=False)

    result = CliRunner().invoke(app, ["worker", *args], env=env)

    assert result.exit_code == 0, result.output
    assert passed["execution_ttl"] == expected
