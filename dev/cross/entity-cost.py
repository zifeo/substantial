"""Python takes over the state written by Rust and TypeScript."""

import asyncio
import os

import substantial as s


def observe(event: s.Observed) -> None:
    if isinstance(event, s.StoreOp):
        assert event.cost is not None
        print("op", event.op, event.attempts, event.cost.nano)


def add(state: dict[str, int], n: int) -> int:
    state["total"] += n
    return state["total"]


async def main() -> None:
    definition = s.entity(
        "counter",
        lambda: {"total": 0},
        lifetime=s.Lifetime.forever,
        commands={"add": add},
        queries={"total": lambda state: state["total"]},
    )
    async with s.Substantial.open(
        os.environ["SUBSTANTIAL_ENTITY_TEST_URL"],
        credentials="env",
        prices=s.Prices("aws-s3-standard-us-east-1-2026-11-09"),
        observe=observe,
    ) as sub:
        counter = sub.entity(definition, "shared")
        print("phase read")
        assert await counter.total() == 3
        print("phase replay")
        assert await counter.add(2, request_id="rust") == 3
        print("phase write")
        assert await counter.add(4, request_id="python") == 7
        print("phase end")
        bounded = sub.entity(
            s.entity(
                "counter",
                lambda: {"total": 0},
                lifetime=s.Lifetime.standard,
                commands={"add": add},
                queries={},
            ),
            "bounded",
        )
        request = os.environ["SUBSTANTIAL_ENTITY_REQUEST"]
        assert await bounded.if_revision(0).add(11, request_id=request) == 11
        await bounded.if_revision(1).close()


if __name__ == "__main__":
    asyncio.run(main())
