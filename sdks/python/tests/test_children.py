"""Transactional child joins through real, single-slot workers."""

import asyncio

import pytest

from absurd_sdk import Absurd, AsyncAbsurd, LostClaimError


@pytest.mark.parametrize("outcome", ["completed", "failed", "cancelled"])
def test_child_replay_after_cleanup(conn, queue_name, outcome):
    queue = queue_name("children")
    ids = []
    calls = []

    def hook(name, params, options):
        calls.append(name)
        return options

    app = Absurd(conn, queue_name=queue, hooks={"before_spawn": hook})
    app.create_queue()

    @app.register_task("child")
    def child(params, ctx):
        if outcome == "failed":
            raise ValueError("child error")
        if outcome == "cancelled":
            ctx.receive_message("never")
        return {"nested": [None]}

    @app.register_task("parent")
    def parent(params, ctx):
        link = ctx.spawn_child("one", "child", {}, max_attempts=1)
        ids.append(link)
        result = ctx.await_child(link["task_id"])
        if result.state == "completed":
            assert result.result == {"nested": [None]}
        if result.state == "failed":
            assert "child error" in str(result.failure)
        return result.state

    task = app.spawn("parent", {}, max_attempts=1)["task_id"]
    app.work_batch()
    snapshot = app.fetch_task_result(task)
    assert snapshot and snapshot.state == "sleeping"
    app.work_batch()
    if outcome == "cancelled":
        snapshot = app.fetch_task_result(ids[0]["task_id"])
        assert snapshot and snapshot.state == "sleeping"
        app.cancel_task(ids[0]["task_id"])
    assert conn.execute("select absurd.cleanup_tasks(%s,0)", (queue,)).fetchone() == (
        1,
    )
    app.work_batch()
    snapshot = app.fetch_task_result(task)
    assert snapshot and snapshot.result == outcome
    assert ids == [ids[0], {**ids[0], "created": False}] and ids[0]["created"]
    assert calls == ["parent", "child"]


def test_async_child_join(db_dsn, queue_name):
    async def run():
        app = AsyncAbsurd(db_dsn, queue_name=queue_name("children_async"))
        try:
            await app.create_queue()

            @app.register_task("child")
            async def child(params, ctx):
                return None

            @app.register_task("parent")
            async def parent(params, ctx):
                link = await ctx.spawn_child("one", "child", {})
                result = await ctx.await_child(link["task_id"])
                assert result.state == "completed" and result.result is None
                assert not link["created"]
                return "joined"

            task = (await app.spawn("parent", {}, max_attempts=1))["task_id"]
            for _ in range(3):
                await app.work_batch()
            snapshot = await app.fetch_task_result(task)
            assert snapshot and snapshot.result == "joined"
        finally:
            await app.close()

    asyncio.run(run())


def test_child_rejects_stale_claim_and_foreign_queue(conn, queue_name):
    app = Absurd(conn, queue_name=queue_name("child_fence"))
    app.create_queue()
    checks = []

    @app.register_task("foreign", queue="another")
    def foreign(params, ctx):
        return None

    @app.register_task("parent")
    def parent(params, ctx):
        with pytest.raises(ValueError):
            ctx.spawn_child("foreign", "foreign", {})
        link = ctx.spawn_child("one", "child", {})
        app.cancel_task(ctx.task_id)
        with pytest.raises(LostClaimError):
            ctx.spawn_child("two", "child", {})
        with pytest.raises(LostClaimError):
            ctx.await_child(link["task_id"])
        checks.append(True)

    app.spawn("parent", {})
    app.work_batch()
    assert checks == [True]
