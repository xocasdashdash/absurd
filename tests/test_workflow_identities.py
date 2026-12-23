"""Identity lifecycle, transactional routing and producer retries."""

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path
from threading import Barrier

import psycopg
import pytest
from psycopg.types.json import Jsonb


def start(db, queue="ids", name="account", key="A", message=None, options=None):
    return db.execute(
        "select * from absurd.start_workflow(%s,%s,%s,'{}',%s,%s,%s)",
        (
            queue,
            key,
            name,
            Jsonb(options or {}),
            message,
            Jsonb(None) if message is not None else None,
        ),
    ).fetchone()


def lookup(db):
    return db.execute("select * from absurd.lookup_workflow('ids','A')").fetchone()


@pytest.mark.parametrize("mode", ["unpartitioned", "partitioned"])
def test_identity_lifetime(client, mode):
    db = client.conn
    db.execute("select absurd.create_queue('ids',%s)", (mode,))
    task, run, attempt, created = start(db, message="one")
    assert created and attempt == 1
    assert start(db, message="one") == (task, run, 1, False)
    assert lookup(db) == (task, run, 1, "pending")
    assert db.execute(
        "select * from absurd.send_workflow_message('ids','A','second','42')"
    ).fetchone() == (2, True)
    with pytest.raises(psycopg.Error, match="different payload"), db.transaction():
        db.execute("select absurd.send_workflow_message('ids','A','one','42')")
    db.execute("select * from absurd.claim_task('ids','w',30,1)")
    assert (
        db.execute(
            "select message from absurd.receive_message('ids',%s,%s,null,'step')",
            (task, run),
        ).fetchone()[0]["id"]
        == "one"
    )
    db.execute("select absurd.complete_run('ids',%s,'{}')", (run,))
    assert lookup(db)[3] == "completed"
    assert start(db, message="one")[3] is False
    with pytest.raises(psycopg.Error, match="terminal"), db.transaction():
        start(db, message="late")
    client.set_fake_now(db.execute("select now()").fetchone()[0] + timedelta(days=1))
    assert client.cleanup_tasks("ids", 0) == 1
    assert lookup(db) is None
    with pytest.raises(psycopg.Error, match="reserved"), db.transaction():
        start(db, message="one")
    client.drop_queue("ids")
    db.execute("select absurd.create_queue('ids')")
    assert start(db)[0] != task


def test_atomic_start_and_scope(client):
    db = client.conn
    db.execute("select absurd.create_queue('ids')")
    db.execute("select absurd.create_queue('other')")
    for kw in [
        {"key": " "},
        {"key": "é" * 257},
        {"message": " "},
        {"options": {"idempotency_key": "other"}},
    ]:
        with pytest.raises(psycopg.Error), db.transaction():
            start(db, **kw)
    with db.transaction(force_rollback=True):
        assert start(db, message="m")[3]
    assert lookup(db) is None
    assert db.execute("select count(*) from absurd.t_ids").fetchone() == (0,)
    task = start(db, options={"headers": {"workflow": "entry"}})[0]
    assert task != start(db, queue="other")[0]
    assert task != start(db, key="a")[0]
    for name in ("account", "different"):
        with pytest.raises(psycopg.Error, match="workflow type"), db.transaction():
            start(db, name=name, message="wrong")
    assert db.execute(
        "select count(*) from absurd.inbox_messages where queue_name='ids'"
    ).fetchone() == (0,)


def test_retry_and_migration(client):
    db = client.conn
    db.execute("select absurd.create_queue('ids')")
    task, run, _, _ = start(db, options={"max_attempts": 1})
    db.execute("select * from absurd.claim_task('ids','worker',30,1)")
    db.execute("select absurd.fail_run('ids',%s,'{}',null)", (run,))
    assert lookup(db)[3] == "failed"
    with pytest.raises(psycopg.Error, match="in place"), db.transaction():
        db.execute(
            """select * from absurd.retry_task('ids',%s,'{"spawn_new":true}')""",
            (task,),
        )
    new = db.execute(
        "select run_id from absurd.retry_task('ids',%s)", (task,)
    ).fetchone()[0]
    migration = (
        Path(__file__).parents[1] / "sql/migrations/0.5.1-main.sql"
    ).read_text()
    db.execute(migration)
    db.execute(migration)
    assert new != run
    assert start(db) == (task, new, 2, False)
    assert lookup(db) == (task, new, 2, "pending")


def test_racing_send_or_start(db_dsn):
    with psycopg.connect(db_dsn, autocommit=True) as db:
        db.execute("select absurd.create_queue('ids')")
        ready = Barrier(8, timeout=10)

        def producer(i):
            with psycopg.connect(db_dsn) as conn:
                conn.execute("set statement_timeout='10s'")
                ready.wait()
                return start(conn, message=str(i % 4))

        try:
            with ThreadPoolExecutor(max_workers=8) as pool:
                results = list(pool.map(producer, range(8)))
            assert len({r[0] for r in results}) == 1
            assert sum(r[3] for r in results) == 1
            assert db.execute("select count(*) from absurd.t_ids").fetchone() == (1,)
            assert db.execute(
                "select count(*) from absurd.inbox_messages where queue_name='ids'"
            ).fetchone() == (4,)
        finally:
            db.execute("select absurd.drop_queue('ids')")
