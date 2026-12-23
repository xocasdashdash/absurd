"""Named workflow and inbox replay through both Python clients."""

import asyncio

import pytest

from absurd_sdk import Absurd, AsyncAbsurd, SpawnOptions


def test_workflow_identity(conn, queue_name):
    app = Absurd(conn, queue_name=queue_name("identity"))
    app.create_queue()

    @app.register_task("subscription")
    def subscription(params, ctx):
        first = ctx.receive_message("first")
        second = ctx.receive_message("second")
        return [ctx.workflow_id, first, second]

    assert app.lookup_workflow("customer") is None
    opts = SpawnOptions(
        workflow_id="customer", start_message={"id": "evt1", "payload": None}
    )
    start = app.spawn("subscription", {}, **opts)
    assert start["created"]
    app.work_batch("worker", 60, 1)
    current = app.lookup_workflow("customer")
    assert current and current["state"] == "sleeping"
    assert not app.spawn("subscription", {}, **opts)["created"]
    assert app.send_message(start["task_id"], "evt1", None) == {
        "sequence": 1,
        "created": False,
    }
    assert app.send_workflow_message("customer", "evt2", {"upgrade": True}) == {
        "sequence": 2,
        "created": True,
    }
    app.work_batch("worker", 60, 1)
    result = app.fetch_task_result(start["task_id"])
    assert result and result.result == [
        "customer",
        {"id": "evt1", "payload": None, "sequence": 1},
        {"id": "evt2", "payload": {"upgrade": True}, "sequence": 2},
    ]
    current = app.lookup_workflow("customer")
    assert current and current["task_id"] == start["task_id"]
    with pytest.raises(ValueError):
        app.spawn("subscription", {}, start_message={"id": "bad", "payload": 1})


def test_async_workflow_identity(db_dsn, queue_name):
    async def run():
        app = AsyncAbsurd(db_dsn, queue_name=queue_name("async_identity"))
        try:
            await app.create_queue()

            @app.register_task("subscription")
            async def subscription(params, ctx):
                a = await ctx.receive_message("a")
                b = await ctx.receive_message("b")
                return [ctx.workflow_id, a["payload"], b["payload"]]

            opts = SpawnOptions(
                workflow_id="customer", start_message={"id": "m1", "payload": 7}
            )
            first = await app.spawn("subscription", {}, **opts)
            assert first["created"]
            await app.work_batch("worker", 60, 1)
            current = await app.lookup_workflow("customer")
            assert current and current["state"] == "sleeping"
            assert not (await app.spawn("subscription", {}, **opts))["created"]
            assert not (await app.send_message(first["task_id"], "m1", 7))["created"]
            assert (await app.send_workflow_message("customer", "m2", None))[
                "sequence"
            ] == 2
            await app.work_batch("worker", 60, 1)
            result = await app.fetch_task_result(first["task_id"])
            assert result and result.result == [
                "customer",
                7,
                None,
            ]
        finally:
            await app.close()

    asyncio.run(run())
