"""Compare the feedstock's run requirements before tagging a release."""

import pytest

from check_conda import check_python, check_recipe


@pytest.fixture
def recipe() -> str:
    return """{% set version = "0.35.0" %}
requirements:
  host:
    - pip
  run:
    - python
    - cachetools >=5.0.0
    - py-key-value-aio >=0.3.0
    - redis-py >=6.2
    - python-tzdata >=2025.2  # [win]
    - prometheus_client >=0.21.1

test:
  requires:
    - pip
"""


@pytest.fixture
def dependencies() -> list[str]:
    return [
        "prometheus-client>=0.21.1",
        "py-key-value-aio[memory,redis]>=0.3.0",
        "redis>=6.2",
        "tzdata>=2025.2; sys_platform == 'win32'",
    ]


def test_matching_recipe(recipe: str, dependencies: list[str]):
    check_recipe(recipe, dependencies)


@pytest.mark.parametrize(
    ("before", "after", "expected"),
    [
        ("- python\n", "- python\n\n    - unexpected\n", "-unexpected"),
        ("    - cachetools >=5.0.0\n", "", "+cachetools >=5.0.0"),
        ("redis-py >=6.2", "redis-py >=6.0", "+redis-py >=6.2"),
        ("  # [win]", "", "+python-tzdata >=2025.2  # [win]"),
        ("- python\n", "- python\n    - croniter\n", "-croniter"),
    ],
)
def test_recipe_drift(
    recipe: str, dependencies: list[str], before: str, after: str, expected: str
):
    with pytest.raises(SystemExit) as error:
        check_recipe(recipe.replace(before, after), dependencies)
    assert expected in str(error.value)


@pytest.mark.parametrize(
    "dependency",
    [
        "httpx; sys_platform == 'darwin'",
        "redis~=7.0",
        "py-key-value-aio[missing]>=0.3.0",
        "py-key-value-aio[filetree]>=0.3.0",
    ],
)
def test_unmapped_requirements_need_review(recipe: str, dependency: str):
    with pytest.raises(SystemExit, match="review"):
        check_recipe(recipe, [dependency])


@pytest.mark.parametrize("minimum", [">=3.10", ">=3.12"])
def test_python_support_differs_from_the_builds(minimum: str):
    with pytest.raises(SystemExit, match="3.11"):
        check_python(minimum, ["linux_64_python3.11.____cpython.yaml", "README"])


def test_python_minimum_must_match_on_each_platform():
    with pytest.raises(SystemExit, match="win_64"):
        check_python(
            ">=3.11",
            [
                "linux_64_python3.11.____cpython.yaml",
                "win_64_python3.12.____cpython.yaml",
            ],
        )


def test_missing_matrix_needs_review():
    with pytest.raises(SystemExit, match="No Python builds"):
        check_python(">=3.11", ["README"])
