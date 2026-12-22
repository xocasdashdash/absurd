"""Transactional child joins, exercised without a notification worker."""

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path
from queue import Queue
import time

import psycopg
import pytest
from psycopg.types.json import Jsonb


def claim(conn, fenced=True, queue="family"):
    fields, fn = (
        ("claim_token", "claim_task_with_token") if fenced else ("null", "claim_task")
    )
    return conn.execute(
        f"select run_id, {fields} from absurd.{fn}(%s,'worker',60,1)", (queue,)
    ).fetchone()


def spawn(conn, parent, step="first", attempts=1):
    return conn.execute(
        "select * from absurd.spawn_child('family',%s,%s,%s,%s,'child','{}',%s)",
        (*parent, step, Jsonb({"max_attempts": attempts})),
    ).fetchone()


def wait(conn, parent, child):
    return conn.execute(
        "select * from absurd.await_child('family',%s,%s,%s,%s)", (*parent, child)
    ).fetchone()


def start(conn, mode="unpartitioned", fenced=True):
    conn.execute("select absurd.create_queue('family',%s)", (mode,))
    task = conn.execute(
        "select task_id from absurd.spawn_task('family','parent','{}','{}')"
    ).fetchone()[0]
    return (task, *claim(conn, fenced))


@pytest.mark.parametrize("mode", ["unpartitioned", "partitioned"])
@pytest.mark.parametrize("fenced", [True, False])
@pytest.mark.parametrize("state", ["completed", "failed", "cancelled"])
def test_terminal_transition_and_wake_are_atomic(client, mode, fenced, state):
    conn = client.conn
    parent = start(conn, mode, fenced)
    child, run, attempt, created = spawn(conn, parent)
    assert created and attempt == 1
    assert spawn(conn, parent) == (child, run, 1, False)
    assert wait(conn, parent, child) == (True, None)
    child_run, token = claim(conn, fenced)
    assert child_run == run
    if state == "cancelled":
        conn.execute(
            "select absurd.schedule_run('family',%s,'infinity',%s)", (run, token)
        )

    def finish():
        if state == "completed":
            conn.execute(
                "select absurd.complete_run('family',%s,'null',%s)", (run, token)
            )
        elif state == "failed":
            conn.execute(
                "select absurd.fail_run('family',%s,%s,null,%s)",
                (run, Jsonb({"message": "failed child"}), token),
            )
        else:
            client.cancel_task("family", child)

    with conn.transaction(force_rollback=True):
        finish()
        assert client.get_run("family", parent[1])["state"] == "pending"
        assert conn.execute(
            "select outcome->>'state' from absurd.task_children where queue_name='family'"
        ).fetchone() == (state,)
    assert conn.execute(
        "select state from absurd.r_family where run_id=%s", (parent[1],)
    ).fetchone() == ("sleeping",)
    assert conn.execute(
        "select outcome from absurd.task_children where queue_name='family'"
    ).fetchone() == (None,)
    finish()
    assert client.get_task("family", parent[0])["state"] == "pending"
    resumed = (parent[0], *claim(conn, fenced))
    assert resumed[1] == parent[1]
    if fenced:
        assert resumed[2] != parent[2]
    suspended, result = wait(conn, resumed, child)
    assert not suspended and result["state"] == state
    if state == "failed":
        assert result["failure"] == {"message": "failed child"}
    if state == "completed":
        assert result["result"] is None
    assert conn.execute("select count(*) from absurd.e_family").fetchone() == (0,)


def test_child_outcome_retained_until_parent_cleanup(client):
    conn = client.conn
    parent = start(conn)
    child, run, _, _ = spawn(conn, parent)
    _, token = claim(conn)
    conn.execute("select absurd.complete_run('family',%s,'42',%s)", (run, token))
    client.set_fake_now(conn.execute("select now()").fetchone()[0] + timedelta(days=1))
    assert client.cleanup_tasks("family", 0) == 1
    assert spawn(conn, parent) == (child, run, 1, False)
    assert wait(conn, parent, child)[1]["result"] == 42
    client.cancel_task("family", parent[0])
    client.set_fake_now(conn.execute("select now()").fetchone()[0] + timedelta(days=2))
    assert client.cleanup_tasks("family", 0) == 1
    assert conn.execute(
        "select count(*) from absurd.task_children where queue_name='family'"
    ).fetchone() == (0,)


def test_stale_parent_and_unrelated_joins_rejected(client):
    conn = client.conn
    parent = start(conn)
    conn.execute(
        "select absurd.schedule_run('family',%s,absurd.current_time(),%s)", parent[1:]
    )
    current = (parent[0], *claim(conn))
    with pytest.raises(psycopg.Error) as exc, conn.transaction():
        spawn(conn, parent)
    assert exc.value.sqlstate == "AB004"
    child, run, _, _ = spawn(conn, current)
    with pytest.raises(psycopg.Error) as exc, conn.transaction():
        wait(conn, parent, child)
    assert exc.value.sqlstate == "AB004"
    with pytest.raises(psycopg.Error, match="not a child"), conn.transaction():
        wait(conn, current, parent[0])
    assert wait(conn, current, child) == (True, None)
    _, token = claim(conn)
    with pytest.raises(psycopg.Error) as exc, conn.transaction():
        conn.execute("select absurd.complete_run('family',%s,'0',%s)", (run, parent[2]))
    assert exc.value.sqlstate == "AB004"
    assert conn.execute(
        "select state from absurd.r_family where run_id=%s", (parent[1],)
    ).fetchone() == ("sleeping",)
    conn.execute("select absurd.complete_run('family',%s,'1',%s)", (run, token))


def test_retry_and_claim_expiry_only_publish_terminal_failure(client):
    conn = client.conn
    parent = start(conn)
    child, _, _, _ = spawn(conn, parent, attempts=2)
    assert wait(conn, parent, child) == (True, None)
    run, token = claim(conn)
    conn.execute(
        "select absurd.fail_run('family',%s,'{}',absurd.current_time(),%s)",
        (run, token),
    )
    assert conn.execute(
        "select state from absurd.r_family where run_id=%s", (parent[1],)
    ).fetchone() == ("sleeping",)
    second, _ = claim(conn)
    assert second != run
    client.set_fake_now(
        conn.execute("select now()").fetchone()[0] + timedelta(minutes=5)
    )
    resumed = (parent[0], *claim(conn))
    assert resumed[1] == parent[1]
    assert wait(conn, resumed, child)[1]["failure"]["name"] == "$ClaimTimeout"


def test_parent_cancellation_and_queue_drop(client):
    conn = client.conn
    parent = start(conn)
    child = spawn(conn, parent)[0]
    wait(conn, parent, child)
    client.cancel_task("family", parent[0])
    client.cancel_task("family", child)
    assert client.get_task("family", parent[0])["state"] == "cancelled"
    client.drop_queue("family")
    assert conn.execute(
        "select count(*) from absurd.task_children where queue_name='family'"
    ).fetchone() == (0,)


def test_registration_and_completion_serialize(db_dsn):
    with psycopg.connect(db_dsn, autocommit=True) as db:
        try:
            parent = start(db)
            child, run, _, _ = spawn(db, parent)
            _, token = claim(db)

            pid = Queue()

            def finish():
                with psycopg.connect(db_dsn) as worker:
                    pid.put(worker.info.backend_pid)
                    worker.execute("set statement_timeout = '10s'")
                    worker.execute(
                        "select absurd.complete_run('family',%s,'1',%s)", (run, token)
                    )

            with ThreadPoolExecutor(max_workers=1) as pool, db.transaction():
                assert wait(db, parent, child) == (True, None)
                future = pool.submit(finish)
                worker_pid = pid.get(timeout=5)
                deadline = time.monotonic() + 5
                while not db.execute(
                    "select pg_backend_pid() = any(pg_blocking_pids(%s))",
                    (worker_pid,),
                ).fetchone()[0]:
                    assert time.monotonic() < deadline
                    time.sleep(0.01)
                assert db.execute(
                    "select state from absurd.r_family where run_id=%s", (parent[1],)
                ).fetchone() == ("sleeping",)
            future.result()
            assert db.execute(
                "select state from absurd.r_family where run_id=%s", (parent[1],)
            ).fetchone() == ("pending",)
        finally:
            db.execute("select absurd.drop_queue('family')")


def test_migration_preserves_existing_links(client):
    conn = client.conn
    parent = start(conn)
    child = spawn(conn, parent)[0]
    wait(conn, parent, child)
    migration = (
        Path(__file__).parents[1] / "sql/migrations/0.5.1-main.sql"
    ).read_text()
    conn.execute(migration)
    conn.execute(migration)
    client.cancel_task("family", child)
    assert client.get_run("family", parent[1])["state"] == "pending"


def test_manual_retry_cannot_rewrite_first_outcome(client):
    conn = client.conn
    parent = start(conn)
    child = spawn(conn, parent)[0]
    run, token = claim(conn)
    conn.execute(
        "select absurd.fail_run('family',%s,%s,null,%s)",
        (run, Jsonb({"message": "first"}), token),
    )
    client.retry_task("family", child, {"max_attempts": 2})
    run, token = claim(conn)
    conn.execute("select absurd.complete_run('family',%s,'42',%s)", (run, token))
    assert wait(conn, parent, child)[1]["failure"] == {"message": "first"}


def test_only_the_awaited_sibling_can_wake_parent(client):
    conn = client.conn
    parent = start(conn)
    a = spawn(conn, parent, "a")[0]
    b = spawn(conn, parent, "b")[0]
    assert wait(conn, parent, b) == (True, None)
    client.cancel_task("family", a)
    assert client.get_task("family", parent[0])["state"] == "sleeping"
    client.cancel_task("family", b)
    resumed = (parent[0], *claim(conn))
    for child in (a, b):
        assert wait(conn, resumed, child)[1]["state"] == "cancelled"


def test_spawn_and_link_rollback_together(client):
    conn = client.conn
    parent = start(conn)
    with conn.transaction(force_rollback=True):
        spawn(conn, parent)
    assert conn.execute("select count(*) from absurd.t_family").fetchone() == (1,)
    assert conn.execute(
        "select count(*) from absurd.task_children where queue_name='family'"
    ).fetchone() == (0,)
    assert spawn(conn, parent)[3]
