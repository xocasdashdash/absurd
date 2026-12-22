from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import time

import psycopg
import pytest
from psycopg import sql
from psycopg.types.json import Jsonb


BASE = datetime(2024, 8, 1, 12, 0, tzinfo=timezone.utc)


def _start_wait(client, queue, event="event", timeout=10, step="wait", options=None):
    client.set_fake_now(BASE)
    spawn = client.spawn_task(queue, "waiter", options=options)
    claim = client.claim_tasks(queue)[0]
    response = client.await_event_resolution(
        queue, spawn.task_id, claim["run_id"], step, event, timeout
    )
    assert response["should_suspend"] is True
    assert response["resolution"] == "pending"
    assert response["payload_is_sql_null"] is True
    return spawn, claim


def _checkpoint(client, queue, task_id, step="wait"):
    return client.conn.execute(
        sql.SQL(
            """select status, state, event_name, timeout_at
               from absurd.{table}
               where task_id = %s and checkpoint_name = %s"""
        ).format(table=client.get_table("c", queue)),
        (task_id, step),
    ).fetchone()


def test_timeout_is_durable_across_replay_retry_and_late_emit(client):
    queue = "durable-timeout"
    client.create_queue(queue)
    spawn, claim = _start_wait(client, queue, options={"max_attempts": 2})
    run_id = claim["run_id"]

    client.set_fake_now(BASE + timedelta(seconds=11))
    assert client.claim_tasks(queue)[0]["run_id"] == run_id

    for timeout in (10, 999, None):
        resolution = client.await_event_resolution(
            queue, spawn.task_id, run_id, "wait", "event", timeout
        )
        assert resolution["should_suspend"] is False
        assert resolution["resolution"] == "timeout"
        assert resolution["payload_is_sql_null"] is True

    client.fail_run(queue, run_id, {"message": "retry after timeout"})
    retry = client.claim_tasks(queue)[0]
    assert retry["run_id"] != run_id
    assert retry["attempt"] == 2

    replayed = client.await_event_resolution(
        queue, spawn.task_id, retry["run_id"], "wait", "event", 999
    )
    assert replayed["resolution"] == "timeout"
    assert replayed["payload_is_sql_null"] is True

    client.emit_event(queue, "event", {"late": True})
    assert _checkpoint(client, queue, spawn.task_id)[0] == "event_timeout"
    assert (
        client.await_event_resolution(
            queue, spawn.task_id, retry["run_id"], "wait", "event", None
        )["resolution"]
        == "timeout"
    )


def test_payload_is_durable_across_retry_and_event_cleanup(client):
    queue = "durable-payload"
    client.create_queue(queue)
    spawn, claim = _start_wait(client, queue, options={"max_attempts": 2})
    payload = {"value": 42}
    client.emit_event(queue, "event", payload)

    resumed = client.claim_tasks(queue)[0]
    assert (
        client.await_event_resolution(
            queue, spawn.task_id, resumed["run_id"], "wait", "event", 10
        )["payload"]
        == payload
    )

    client.fail_run(queue, resumed["run_id"], {"message": "retry after payload"})
    client.set_fake_now(BASE + timedelta(seconds=1))
    assert client.cleanup_events(queue, 0) == 1
    retry = client.claim_tasks(queue)[0]
    replayed = client.await_event_resolution(
        queue, spawn.task_id, retry["run_id"], "wait", "event", 999
    )
    assert replayed["resolution"] == "payload"
    assert replayed["payload"] == payload
    assert replayed["payload_is_sql_null"] is False
    assert client.conn.execute(
        sql.SQL("select count(*) from absurd.{}").format(client.get_table("e", queue))
    ).fetchone() == (0,)


def test_pending_retry_reuses_original_deadline(client):
    queue = "durable-original-deadline"
    client.create_queue(queue)
    spawn, claim = _start_wait(client, queue, options={"max_attempts": 2})

    client.fail_run(queue, claim["run_id"], {"message": "retry while pending"})
    client.set_fake_now(BASE + timedelta(seconds=5))
    retry = client.claim_tasks(queue)[0]
    response = client.await_event_resolution(
        queue, spawn.task_id, retry["run_id"], "wait", "event", 999
    )
    assert response["should_suspend"] is True

    wait = client.conn.execute(
        sql.SQL("select timeout_at from absurd.{table} where run_id = %s").format(
            table=client.get_table("w", queue)
        ),
        (retry["run_id"],),
    ).fetchone()
    assert wait[0] == BASE + timedelta(seconds=10)


def test_json_null_payload_is_not_timeout_or_sql_null(client):
    queue = "durable-json-null"
    client.create_queue(queue)
    spawn, claim = _start_wait(client, queue)
    client.emit_event(queue, "event", None)

    resumed = client.claim_tasks(queue)[0]
    resolution = client.await_event_resolution(
        queue, spawn.task_id, resumed["run_id"], "wait", "event", 10
    )
    assert resolution["should_suspend"] is False
    assert resolution["resolution"] == "payload"
    assert resolution["payload"] is None
    assert resolution["payload_is_sql_null"] is False
    assert _checkpoint(client, queue, spawn.task_id)[0] == "event_payload"


def test_same_name_reawait_returns_recorded_payload(client):
    queue = "durable-same-name"
    client.create_queue(queue)
    spawn, claim = _start_wait(client, queue)
    client.emit_event(queue, "event", {"stable": True})
    resumed = client.claim_tasks(queue)[0]

    for timeout in (10, 0, 999, None):
        response = client.await_event_resolution(
            queue, spawn.task_id, resumed["run_id"], "wait", "event", timeout
        )
        assert response["resolution"] == "payload"
        assert response["payload"] == {"stable": True}


def test_multiple_waiters_have_independent_first_resolution_wins(client):
    queue = "durable-multiple-waiters"
    client.create_queue(queue)
    client.set_fake_now(BASE)
    first = client.spawn_task(queue, "waiter")
    second = client.spawn_task(queue, "waiter")
    claims = client.claim_tasks(queue, qty=2)
    by_task = {claim["task_id"]: claim for claim in claims}

    client.await_event_resolution(
        queue, first.task_id, by_task[first.task_id]["run_id"], "wait", "event", 10
    )
    client.await_event_resolution(
        queue, second.task_id, by_task[second.task_id]["run_id"], "wait", "event", 100
    )

    client.set_fake_now(BASE + timedelta(seconds=11))
    first_resumed = client.claim_tasks(queue)[0]
    assert first_resumed["task_id"] == first.task_id
    assert (
        client.await_event_resolution(
            queue, first.task_id, first_resumed["run_id"], "wait", "event", 10
        )["resolution"]
        == "timeout"
    )

    client.emit_event(queue, "event", {"broadcast": True})
    assert _checkpoint(client, queue, first.task_id)[0] == "event_timeout"
    assert _checkpoint(client, queue, second.task_id)[0] == "event_payload"

    second_resumed = client.claim_tasks(queue)[0]
    assert second_resumed["task_id"] == second.task_id
    assert client.await_event_resolution(
        queue, second.task_id, second_resumed["run_id"], "wait", "event", 100
    )["payload"] == {"broadcast": True}


def test_cleanup_preserves_in_flight_wait_and_cancellation_clears_wakeup(client):
    queue = "durable-cleanup-cancel"
    client.create_queue(queue)
    spawn, claim = _start_wait(client, queue, timeout=100)

    assert client.cleanup_events(queue, 0) == 0
    assert client.cleanup_tasks(queue, 0) == 0
    assert client.get_run(queue, claim["run_id"])["state"] == "sleeping"

    client.cancel_task(queue, spawn.task_id)
    run = client.get_run(queue, claim["run_id"])
    assert run["state"] == "cancelled"
    assert run["wake_event"] is None
    assert run["event_payload"] is None
    assert client.get_task_result(queue, spawn.task_id)["state"] == "cancelled"

    with pytest.raises(psycopg.Error) as exc:
        client.await_event_resolution(
            queue, spawn.task_id, claim["run_id"], "wait", "event", 100
        )
    assert exc.value.sqlstate == "AB001"


def test_missing_event_row_does_not_starve_timeout_resolution(client):
    queue = "durable-missing-event-row"
    client.create_queue(queue)
    spawn, claim = _start_wait(client, queue)
    client.conn.execute(
        sql.SQL("delete from absurd.{table} where event_name = 'event'").format(
            table=client.get_table("e", queue)
        )
    )

    client.set_fake_now(BASE + timedelta(seconds=11))
    resumed = client.claim_tasks(queue)[0]
    resolution = client.await_event_resolution(
        queue, spawn.task_id, resumed["run_id"], "wait", "event", 10
    )
    assert resolution["resolution"] == "timeout"


def test_schedule_run_clears_stale_payload_without_losing_resolution(client):
    queue = "durable-schedule-clears-payload"
    client.create_queue(queue)
    spawn, claim = _start_wait(client, queue)
    client.emit_event(queue, "event", {"value": 42})
    resumed = client.claim_tasks(queue)[0]
    assert client.get_run(queue, resumed["run_id"])["event_payload"] == {"value": 42}

    wake_at = BASE + timedelta(seconds=30)
    client.schedule_run(queue, resumed["run_id"], wake_at)
    scheduled = client.get_run(queue, resumed["run_id"])
    assert scheduled["wake_event"] is None
    assert scheduled["event_payload"] is None

    client.set_fake_now(wake_at)
    replayed = client.claim_tasks(queue)[0]
    resolution = client.await_event_resolution(
        queue, spawn.task_id, replayed["run_id"], "wait", "event", 10
    )
    assert resolution["resolution"] == "payload"
    assert resolution["payload"] == {"value": 42}


def test_immediate_retry_from_claim_expiry_is_visible_to_same_claim(client):
    queue = "durable-real-clock-retry"
    client.create_queue(queue)
    spawn = client.spawn_task(queue, "waiter", options={"max_attempts": 2})
    first = client.claim_tasks(queue, claim_timeout=1)[0]
    client.conn.execute(
        sql.SQL(
            """update absurd.{table}
               set claim_expires_at = absurd.current_time() - interval '1 second'
               where run_id = %s"""
        ).format(table=client.get_table("r", queue)),
        (first["run_id"],),
    )

    second = client.claim_tasks(queue, claim_timeout=60)[0]
    assert second["run_id"] != first["run_id"]
    assert second["task_id"] == spawn.task_id
    assert second["attempt"] == 2


def test_recorded_resolution_survives_connection_restart(db_dsn):
    queue = "durable-restart"
    event = "event"

    def connect(app):
        conn = psycopg.connect(db_dsn, autocommit=True)
        conn.execute("set timezone to 'UTC'")
        conn.execute("select set_config('application_name', %s, false)", (app,))
        conn.execute(
            "select set_config('absurd.fake_now', %s, false)", (BASE.isoformat(),)
        )
        return conn

    setup = connect("durable-restart-setup")
    try:
        setup.execute("select absurd.create_queue(%s)", (queue,))
        task_id, run_id = setup.execute(
            "select task_id, run_id from absurd.spawn_task(%s, 'waiter', '{}', '{\"max_attempts\": 2}')",
            (queue,),
        ).fetchone()
        token = setup.execute(
            "select claim_token from absurd.claim_task_with_token(%s, 'first', 60, 1)",
            (queue,),
        ).fetchone()[0]
        assert setup.execute(
            "select should_suspend from absurd.await_event_with_resolution(%s, %s, %s, 'wait', %s, 10, %s)",
            (queue, task_id, run_id, event, token),
        ).fetchone()[0]
        setup.execute(
            "select absurd.emit_event(%s, %s, %s)",
            (queue, event, Jsonb({"durable": True})),
        )
    finally:
        setup.close()

    restarted = connect("durable-restart-restarted")
    try:
        run_id, current_token = restarted.execute(
            "select run_id, claim_token from absurd.claim_task_with_token(%s, 'second', 60, 1)",
            (queue,),
        ).fetchone()
        row = restarted.execute(
            """select resolution, payload from absurd.await_event_with_resolution(
                   %s, %s, %s, 'wait', %s, 999, %s)""",
            (queue, task_id, run_id, event, current_token),
        ).fetchone()
        assert row == ("payload", {"durable": True})
    finally:
        restarted.execute("select absurd.drop_queue(%s)", (queue,))
        restarted.close()


def _wait_for_lock(db_dsn, application_name):
    deadline = time.monotonic() + 5
    with psycopg.connect(db_dsn, autocommit=True) as conn:
        while time.monotonic() < deadline:
            row = conn.execute(
                "select wait_event_type from pg_stat_activity where application_name = %s",
                (application_name,),
            ).fetchone()
            if row and row[0] == "Lock":
                return
            time.sleep(0.01)
    raise AssertionError(f"{application_name} did not block on a lock")


@pytest.mark.parametrize("winner", ["emit", "timeout"])
def test_emit_timeout_race_first_recorded_resolution_wins(db_dsn, winner):
    queue = f"durable-race-{winner}"
    event = "event"
    payload = {"winner": winner}

    def connect(app):
        conn = psycopg.connect(db_dsn, autocommit=True)
        conn.execute("set timezone to 'UTC'")
        conn.execute("select set_config('application_name', %s, false)", (app,))
        conn.execute(
            "select set_config('absurd.fake_now', %s, false)",
            ((BASE + timedelta(seconds=11)).isoformat(),),
        )
        conn.execute("set statement_timeout = '10s'")
        return conn

    setup = connect("setup")
    setup.execute(
        "select set_config('absurd.fake_now', %s, false)", (BASE.isoformat(),)
    )
    locker = None
    try:
        setup.execute("select absurd.create_queue(%s)", (queue,))
        task_id, run_id = setup.execute(
            "select task_id, run_id from absurd.spawn_task(%s, 'waiter', '{}', '{}')",
            (queue,),
        ).fetchone()
        setup.execute(
            "select * from absurd.claim_task(%s, 'worker', 60, 1)", (queue,)
        ).fetchall()
        setup.execute(
            "select * from absurd.await_event(%s, %s, %s, 'wait', %s, 10)",
            (queue, task_id, run_id, event),
        ).fetchall()

        locker = connect("locker")
        locker.execute("begin")
        locker.execute(
            sql.SQL(
                "select 1 from absurd.{table} where task_id = %s and checkpoint_name = 'wait' for update"
            ).format(table=sql.Identifier(f"c_{queue}")),
            (task_id,),
        ).fetchone()

        def emit():
            with connect(f"emit-{winner}") as conn:
                conn.execute(
                    "select absurd.emit_event(%s, %s, %s)",
                    (queue, event, Jsonb(payload)),
                )

        with ThreadPoolExecutor(max_workers=1) as pool:
            if winner == "emit":
                # Emitter holds the event and is waiting for our checkpoint.
                pending = pool.submit(emit)
                _wait_for_lock(db_dsn, f"emit-{winner}")
                ready = setup.execute(
                    "select task_id from absurd.spawn_task(%s, 'other', '{}', '{}')",
                    (queue,),
                ).fetchone()
                assert setup.execute(
                    "select task_id from absurd.claim_task(%s, 'racer', 60, 1)",
                    (queue,),
                ).fetchall() == [ready]
                locker.execute("rollback")
            else:
                # A locked checkpoint alone must also be skipped. Let the
                # lock owner resolve it and hold the transaction open.
                assert (
                    setup.execute(
                        "select run_id from absurd.claim_task(%s, 'racer', 60, 1)",
                        (queue,),
                    ).fetchall()
                    == []
                )
                assert locker.execute(
                    "select run_id from absurd.claim_task(%s, 'racer', 60, 1)",
                    (queue,),
                ).fetchall() == [(run_id,)]
                pending = pool.submit(emit)
                _wait_for_lock(db_dsn, f"emit-{winner}")
                locker.execute("commit")
            pending.result(timeout=10)

        status, state = setup.execute(
            sql.SQL(
                "select status, state from absurd.{table} where task_id = %s and checkpoint_name = 'wait'"
            ).format(table=sql.Identifier(f"c_{queue}")),
            (task_id,),
        ).fetchone()
        if winner == "emit":
            assert status == "event_payload"
            assert state == payload
        else:
            assert status == "event_timeout"
            assert state is None
    finally:
        if locker is not None:
            locker.execute("rollback")
            locker.close()
        setup.execute("select absurd.drop_queue(%s)", (queue,))
        setup.close()


@pytest.mark.parametrize("mode", ["unpartitioned", "partitioned"])
def test_placeholder_lifecycle_and_due_order(client, mode):
    queue = "wait_gc"
    client.create_queue(queue, mode)
    first, _ = _start_wait(client, queue, event="first", timeout=1)
    second, _ = _start_wait(client, queue, event="second", timeout=2)
    cancelled, _ = _start_wait(client, queue, event="cancelled", timeout=None)
    client.cancel_task(queue, cancelled.task_id)
    client.set_fake_now(BASE + timedelta(seconds=5))
    assert client.claim_tasks(queue, qty=1)[0]["task_id"] == first.task_id
    assert _checkpoint(client, queue, second.task_id)[0] == "event_pending"
    assert client.cleanup_events(queue, 0) == 1
    assert client.claim_tasks(queue, qty=1)[0]["task_id"] == second.task_id
    client.complete_run(queue, first.run_id, {})
    client.complete_run(queue, second.run_id, {})
    client.set_fake_now(BASE + timedelta(days=1))
    assert client.cleanup_tasks(queue, 0) == 3
    assert client.cleanup_events(queue, 0) == 2
    assert client.conn.execute(
        sql.SQL("select count(*) from absurd.{}").format(client.get_table("e", queue))
    ).fetchone() == (0,)


@pytest.mark.parametrize("mode", ["unpartitioned", "partitioned"])
def test_broadcast_and_read_only_replay(client, mode):
    queue = "durable_fanout"
    client.create_queue(queue, mode)
    client.set_fake_now(BASE)
    for _ in range(32):
        client.spawn_task(queue, "waiter")
    for run in client.claim_tasks(queue, qty=32):
        assert client.await_event_resolution(
            queue, run["task_id"], run["run_id"], "wait", "broadcast"
        )["should_suspend"]
    client.emit_event(queue, "broadcast", None)
    client.emit_event(queue, "broadcast", {"ignored": True})
    runs = client.claim_tasks(queue, qty=32)
    assert len(runs) == 32
    for run in runs:
        args = (queue, run["task_id"], run["run_id"])
        assert client.conn.execute(
            "select status, state is null from absurd.get_task_checkpoint_states(%s,%s,%s,null)",
            args,
        ).fetchall() == [("event_payload", False)]
        lookup = sql.SQL("select ctid from absurd.{} where run_id = %s").format(
            client.get_table("r", queue)
        )
        before = client.conn.execute(lookup, (run["run_id"],)).fetchone()
        result = client.await_event_resolution(*args, "wait", "broadcast")
        assert result["resolution"] == "payload"
        assert result["payload"] is None and not result["payload_is_sql_null"]
        assert client.conn.execute(lookup, (run["run_id"],)).fetchone() == before


def test_cleanup_registration_emit_serialization(db_dsn):
    queue = "durable_registration_cleanup"
    with psycopg.connect(db_dsn, autocommit=True) as setup:
        setup.execute("select absurd.create_queue(%s)", (queue,))
        try:
            task, run = setup.execute(
                "select task_id, run_id from absurd.spawn_task(%s, 'wait', '{}', '{}')",
                (queue,),
            ).fetchone()
            setup.execute("select * from absurd.claim_task(%s,'w',60,1)", (queue,))
            setup.execute("select absurd.emit_event(%s, 'key', '1')", (queue,))

            def register():
                with psycopg.connect(db_dsn, application_name="gc-register") as conn:
                    conn.execute("set statement_timeout = '10s'")
                    return conn.execute(
                        "select should_suspend from absurd.await_event(%s,%s,%s,'wait','key',null)",
                        (queue, task, run),
                    ).fetchone()

            def emit():
                with psycopg.connect(db_dsn, application_name="gc-emit") as conn:
                    conn.execute("set statement_timeout = '10s'")
                    conn.execute("select absurd.emit_event(%s, 'key', '2')", (queue,))

            with (
                ThreadPoolExecutor(max_workers=2) as pool,
                psycopg.connect(db_dsn) as gate,
            ):
                gate.execute(
                    "select 1 from absurd.r_durable_registration_cleanup for update"
                )
                with psycopg.connect(db_dsn) as cleanup:
                    assert cleanup.execute(
                        "select absurd.cleanup_events(%s,0)", (queue,)
                    ).fetchone() == (1,)
                    waiting = pool.submit(register)
                    _wait_for_lock(db_dsn, "gc-register")
                # The delete committed. Registration must recreate the event
                # lock before reaching the run row held by gate.
                deadline = time.monotonic() + 5
                while not setup.execute(
                    """select exists (select from pg_stat_activity
                       where application_name = 'gc-register'
                         and %s = any(pg_blocking_pids(pid)))""",
                    (gate.info.backend_pid,),
                ).fetchone()[0]:
                    assert time.monotonic() < deadline
                    time.sleep(0.01)
                emitting = pool.submit(emit)
                _wait_for_lock(db_dsn, "gc-emit")
                gate.commit()
                assert waiting.result(timeout=10) == (True,)
                emitting.result(timeout=10)
            assert setup.execute(
                "select state from absurd.r_durable_registration_cleanup"
            ).fetchone() == ("pending",)
            assert setup.execute(
                "select status,state from absurd.c_durable_registration_cleanup"
            ).fetchone() == ("event_payload", 2)
        finally:
            setup.execute("select absurd.drop_queue(%s)", (queue,))


def test_legacy_backfill_runs_once(client):
    queue = "legacy_events"
    client.create_queue(queue)
    spawn, _ = _start_wait(client, queue, timeout=37)
    conn = client.conn
    client.emit_event(queue, "json_null", None)
    # Reconstruct the legacy table layout with the original w_ registration.
    conn.execute("delete from absurd.c_legacy_events")
    conn.execute("alter table absurd.c_legacy_events drop event_name, drop timeout_at")
    conn.execute("alter table absurd.e_legacy_events drop emitted")
    migration = (
        Path(__file__).parents[1] / "sql/migrations/0.5.1-main.sql"
    ).read_text()
    conn.execute(migration)
    assert _checkpoint(client, queue, spawn.task_id)[3] == BASE + timedelta(seconds=37)
    rows = "select event_name, emitted, ctid from absurd.e_legacy_events order by 1"
    before = conn.execute(rows).fetchall()
    assert [(k, sent) for k, sent, _ in before] == [
        ("event", False),
        ("json_null", True),
    ]
    conn.execute(migration)
    assert conn.execute(rows).fetchall() == before
    client.emit_event(queue, "event", {"ok": True})
    assert _checkpoint(client, queue, spawn.task_id)[0:2] == (
        "event_payload",
        {"ok": True},
    )
