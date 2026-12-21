"""Small opt-in comparison using one disposable PostgreSQL 16 container.

Run with the tests project's Python environment, passing trusted schema
files in comparison order. No external database configuration is used.
The elapsed times include one client call per sample. WAL is cluster-wide.
"""

import argparse
from pathlib import Path
from statistics import median
from time import monotonic

import psycopg
from testcontainers.postgres import PostgresContainer


def measure(db, statement):
    lsn = db.execute("select pg_current_wal_insert_lsn()").fetchone()[0]
    start = monotonic()
    db.execute(statement)
    elapsed = (monotonic() - start) * 1000
    wal = db.execute(
        "select pg_wal_lsn_diff(pg_current_wal_insert_lsn(), %s)", (lsn,)
    ).fetchone()[0]
    return round(elapsed, 1), int(wal)


def sample(db, mode):
    db.execute("select absurd.create_queue('load', %s)", (mode,))
    db.execute("select * from absurd.spawn_task('load','worker','{}','{}')")
    db.execute("select * from absurd.claim_task('load','owner',300,1)")
    checkpoint = measure(
        db,
        """do $$
        declare t uuid; r uuid;
        begin
          select task_id, run_id into t, r from absurd.r_load;
          for j in 1..500 loop
            perform absurd.set_task_checkpoint_state('load', t, 's'||j, '1', r, null);
          end loop;
        end; $$""",
    )
    idle = measure(
        db,
        """do $$ begin
          for j in 1..100 loop
            perform * from absurd.claim_task('load','worker',300,1);
          end loop;
        end; $$""",
    )
    db.execute(
        """do $$
        declare x record;
        begin
          for j in 1..500 loop
            perform * from absurd.spawn_task('load','wait','{}','{}');
          end loop;
          for x in select * from absurd.claim_task('load','owner',300,500) loop
            perform * from absurd.await_event('load',x.task_id,x.run_id,'wait','event',null);
          end loop;
        end; $$"""
    )
    emit = measure(db, "select absurd.emit_event('load','event','1')")
    assert db.execute(
        "select count(*) from absurd.r_load where state='pending'"
    ).fetchone() == (500,)
    db.execute("select absurd.drop_queue('load')")
    return checkpoint, idle, emit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("schemas", nargs="+", type=Path)
    args = parser.parse_args()
    with PostgresContainer("postgres:16-alpine") as container:
        url = container.get_connection_url().replace(
            "postgresql+psycopg2:", "postgresql:"
        )
        with psycopg.connect(url, autocommit=True) as db:
            for schema in args.schemas:
                db.execute("drop schema if exists absurd cascade")
                db.execute(schema.read_text())
                for mode in ("unpartitioned", "partitioned"):
                    samples = [sample(db, mode) for _ in range(3)]
                    for name, measurements in zip(
                        ("500 checkpoints", "100 idle polls", "500 recipients"),
                        zip(*samples),
                    ):
                        ms, wal = map(median, zip(*measurements))
                        print(
                            schema, mode, name, f"{ms} ms, {wal} WAL bytes", flush=True
                        )


if __name__ == "__main__":
    main()
