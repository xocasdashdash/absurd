"""Task inbox invariants with real Postgres locks and independent sessions."""

import time
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path
from queue import Queue

import psycopg
import pytest
from psycopg.types.json import Jsonb


def start(db, mode="unpartitioned"):
    db.execute("select absurd.create_queue('mail',%s)", (mode,))
    return db.execute(
        """select task_id from absurd.spawn_task('mail','recipient','{}',
            '{"max_attempts":3}')"""
    ).fetchone()[0]


def claim(db, fenced=True):
    fn, token = (
        ("claim_task_with_token", "claim_token") if fenced else ("claim_task", "null")
    )
    return db.execute(
        f"select run_id,{token} from absurd.{fn}('mail','worker',30,1)"
    ).fetchone()


def send(db, task, key, payload):
    return db.execute(
        "select * from absurd.send_message('mail',%s,%s,%s)",
        (task, key, Jsonb(payload)),
    ).fetchone()


def receive(db, task, run, step):
    return db.execute(
        "select * from absurd.receive_message('mail',%s,%s,%s,%s)", (task, *run, step)
    ).fetchone()


@pytest.mark.parametrize("mode", ["unpartitioned", "partitioned"])
@pytest.mark.parametrize("fenced", [True, False])
def test_fifo_rollback_replay_and_cleanup(client, mode, fenced):
    db = client.conn
    task = start(db, mode)
    assert send(db, task, "first", None) == (1, True)
    assert send(db, task, "first", None) == (1, False)
    with pytest.raises(psycopg.Error, match="different payload"), db.transaction():
        send(db, task, "first", 1)
    run = claim(db, fenced)
    first = (False, {"id": "first", "sequence": 1, "payload": None})
    with db.transaction(force_rollback=True):
        assert receive(db, task, run, "a") == first
    assert receive(db, task, run, "b") == first
    assert receive(db, task, run, "b") == first
    assert receive(db, task, run, "c") == (True, None)
    with db.transaction(force_rollback=True):
        assert send(db, task, "second", 42) == (2, True)
        assert claim(db, fenced)
    assert claim(db, fenced) is None
    assert send(db, task, "first", None) == (1, False)
    assert claim(db, fenced) is None
    assert send(db, task, "second", 42) == (2, True)
    new = claim(db, fenced)
    if fenced:
        with pytest.raises(psycopg.Error) as exc, db.transaction():
            receive(db, task, run, "c")
        assert exc.value.sqlstate == "AB004"
    assert receive(db, task, new, "b") == first
    assert receive(db, task, new, "c")[1]["payload"] == 42
    db.execute("select absurd.complete_run('mail',%s,'{}',%s)", new)
    assert send(db, task, "second", 42) == (2, False)
    with pytest.raises(psycopg.Error, match="terminal"), db.transaction():
        send(db, task, "third", 3)
    client.set_fake_now(db.execute("select now()").fetchone()[0] + timedelta(days=1))
    assert client.cleanup_tasks("mail", 0) == 1
    assert db.execute(
        "select count(*) from absurd.inbox_messages where queue_name='mail'"
    ).fetchone() == (0,)


def test_claim_expiry_after_consumption(client):
    db = client.conn
    task = start(db)
    run = claim(db)
    send(db, task, "one", 1)
    send(db, task, "two", 2)
    first = receive(db, task, run, "a")
    client.set_fake_now(db.execute("select now()").fetchone()[0] + timedelta(minutes=5))
    # Expiry maintenance schedules the next attempt.
    new = claim(db)
    if not new:
        client.set_fake_now(
            db.execute("select now()").fetchone()[0] + timedelta(minutes=10)
        )
        new = claim(db)
    assert new and run[0] != new[0]
    with pytest.raises(psycopg.Error) as exc, db.transaction():
        receive(db, task, run, "b")
    assert exc.value.sqlstate == "AB004"
    assert receive(db, task, new, "a") == first
    assert receive(db, task, new, "b")[1]["sequence"] == 2


def test_unrelated_timer_cancellation_migration_and_drop(client):
    db = client.conn
    task = start(db)
    run = claim(db)
    db.execute("select absurd.schedule_run('mail',%s,'infinity',%s)", run)
    send(db, task, "one", 1)
    assert claim(db) is None
    migration = (
        Path(__file__).parents[1] / "sql/migrations/0.5.1-main.sql"
    ).read_text()
    db.execute(migration)
    db.execute(migration)
    assert send(db, task, "one", 1) == (1, False)
    client.cancel_task("mail", task)
    with pytest.raises(psycopg.Error, match="terminal"), db.transaction():
        send(db, task, "two", 2)
    client.drop_queue("mail")
    assert db.execute(
        "select count(*) from absurd.inbox_messages where queue_name='mail'"
    ).fetchone() == (0,)


def test_concurrent_producers(db_dsn):
    with psycopg.connect(db_dsn, autocommit=True) as db:
        task = start(db)
        try:

            def produce(i):
                with psycopg.connect(db_dsn) as sender:
                    sender.execute("set statement_timeout='10s'")
                    return i, send(sender, task, str(i), i)

            with ThreadPoolExecutor(max_workers=8) as pool:
                results = list(pool.map(produce, list(range(12)) * 2))
            assert sum(created for _, (_, created) in results) == 12
            by_seq = {seq: i for i, (seq, _) in results}
            run = claim(db)
            for seq in range(1, 13):
                assert receive(db, task, run, str(seq))[1] == {
                    "sequence": seq,
                    "id": str(by_seq[seq]),
                    "payload": by_seq[seq],
                }
            assert receive(db, task, run, "empty") == (True, None)
        finally:
            db.execute("select absurd.drop_queue('mail')")


@pytest.mark.parametrize("receive_first", [True, False])
def test_racing_wait_and_send(db_dsn, receive_first):
    with psycopg.connect(db_dsn, autocommit=True) as db:
        task = start(db)
        try:
            run = claim(db)
            pid = Queue()

            def other():
                with psycopg.connect(db_dsn) as worker:
                    worker.execute("set statement_timeout='10s'")
                    pid.put(worker.info.backend_pid)
                    return (
                        send(worker, task, "one", 1)
                        if receive_first
                        else receive(worker, task, run, "step")
                    )

            with ThreadPoolExecutor(max_workers=1) as pool, db.transaction():
                if receive_first:
                    assert receive(db, task, run, "step") == (True, None)
                else:
                    assert send(db, task, "one", 1) == (1, True)
                future = pool.submit(other)
                worker = pid.get(timeout=5)
                deadline = time.monotonic() + 5
                while not db.execute(
                    "select pg_backend_pid()=any(pg_blocking_pids(%s))", (worker,)
                ).fetchone()[0]:
                    assert time.monotonic() < deadline
                    time.sleep(0.01)
            result = future.result()
            if receive_first:
                assert result == (1, True)
                run = claim(db)
            else:
                assert result[1]["sequence"] == 1
            assert receive(db, task, run, "step")[1]["sequence"] == 1
        finally:
            db.execute("select absurd.drop_queue('mail')")


def test_identity_and_validation(client):
    db = client.conn
    target = start(db)
    run = claim(db)
    other = db.execute(
        "select task_id from absurd.spawn_task('mail','other','{}')"
    ).fetchone()[0]
    for key in ["", " ", "\t", "é" * 257]:
        with pytest.raises(psycopg.Error, match="Message ID"), db.transaction():
            send(db, target, key, 1)
    with pytest.raises(psycopg.Error, match="SQL NULL"), db.transaction():
        db.execute("select absurd.send_message('mail',%s,'key',null)", (target,))
    assert send(db, target, "key", 1) == (1, True)
    assert send(db, other, "key", 2) == (1, True)
    for task, token in [(other, run[1]), (target, None)]:
        with pytest.raises(psycopg.Error) as exc, db.transaction():
            receive(db, task, (run[0], token), "take")
        assert exc.value.sqlstate == "AB004"
    assert receive(db, target, run, "take")[1]["payload"] == 1
    assert receive(db, other, claim(db), "take")[1]["payload"] == 2


def test_cancellation_of_inbox_wait(client):
    db = client.conn
    task = start(db)
    assert receive(db, task, claim(db), "first") == (True, None)
    db.execute("select absurd.emit_event('mail','first','123')")
    assert claim(db) is None
    client.cancel_task("mail", task)
    with pytest.raises(psycopg.Error, match="terminal"), db.transaction():
        send(db, task, "late", 3)
    assert claim(db) is None
