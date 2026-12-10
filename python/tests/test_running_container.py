"""The containers that the test suite starts end with it, however it ends."""

import gc
import socket
import subprocess
import sys
import warnings
from collections.abc import Generator
from contextlib import closing, suppress
from pathlib import Path

import docker.errors
import pytest
from docker import DockerClient

from tests._container import BASE_IMAGE, running_container
from tests.conftest import skip_memory

pytestmark = skip_memory


@pytest.fixture
def docker_client() -> Generator[DockerClient, None, None]:
    with closing(DockerClient.from_env()) as client:
        yield client


def wait_until_removed(client: DockerClient, container_id: str) -> None:
    with suppress(docker.errors.NotFound):
        client.containers.get(container_id).wait(condition="removed", timeout=10)


def test_an_interrupted_test_process_leaves_no_container(docker_client: DockerClient):
    with (
        pytest.raises(KeyboardInterrupt),
        running_container(docker_client, BASE_IMAGE, "interrupted") as container,
    ):
        raise KeyboardInterrupt

    assert container.id
    wait_until_removed(docker_client, container.id)


START_A_CONTAINER = """
from docker import DockerClient
from tests._container import BASE_IMAGE, running_container

with running_container(DockerClient.from_env(), BASE_IMAGE, "killed") as container:
    print(container.id, flush=True)
    input()
"""


def test_a_killed_test_process_leaves_no_container(docker_client: DockerClient):
    with subprocess.Popen(
        [sys.executable, "-c", START_A_CONTAINER],
        # The directory that has the tests package
        cwd=Path(__file__).parents[1],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    ) as process:
        assert process.stdout
        container_id = process.stdout.readline().strip()
        process.kill()

    assert container_id
    wait_until_removed(docker_client, container_id)


def test_a_refused_start_leaves_no_connection_open(docker_client: DockerClient):
    with (
        socket.create_server(("0.0.0.0", 0)) as taken,
        pytest.raises(docker.errors.APIError),
        running_container(
            docker_client,
            BASE_IMAGE,
            "refused",
            ports={"6379/tcp": taken.getsockname()[1]},
        ),
    ):
        raise AssertionError("Docker started a container on a taken port")

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        gc.collect()

    assert [w.message for w in caught if w.category is ResourceWarning] == []
