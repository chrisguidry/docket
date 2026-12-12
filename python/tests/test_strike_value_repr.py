"""A strike value whose repr raises must not stop the strike monitor."""

import asyncio

from docket import Docket, StrikeList, Worker
from docket.strikelist import Operator, Strike


class Region:
    """A strike value that hashes and compares, but whose repr raises."""

    def __init__(self, name: str) -> None:
        self.name = name

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Region) and other.name == self.name

    def __hash__(self) -> int:
        return hash(self.name)

    def __repr__(self) -> str:
        raise RuntimeError("no repr")


async def greet() -> None: ...


async def test_a_worker_runs_after_a_strike_whose_value_has_no_repr(docket: Docket):
    async with StrikeList(url=docket.url, name=docket.name) as strikes:
        await strikes.strike(None, "region", "==", Region("eu"))
    await docket.add(greet)()

    async with Docket(name=docket.name, url=docket.url) as later:
        later.register(greet)
        async with Worker(later) as worker:
            await asyncio.wait_for(worker.run_until_finished(), timeout=10)

        assert later.strike_list.is_stricken({"region": Region("eu")})


def test_an_unrepresentable_value_is_named_by_its_type():
    strike = Strike(None, "region", Operator.EQUAL, Region("eu"))

    assert "<unrepresentable Region>" in strike.call_repr()
    assert strike.labels()["docket.value"] == "<unrepresentable Region>"
