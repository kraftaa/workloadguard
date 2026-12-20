#!/usr/bin/env python3
"""Exercise indexed upserts, atomic cursor recovery, and delete reconciliation."""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path


HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
PROOF = HERE.parent / "proof"
BINARY = ROOT / "target" / "debug" / "workloadguard"
SOURCE_PORT = int(os.environ.get("WORKLOADGUARD_SYNC_SOURCE_PORT", "55438"))
TARGET_PORT = int(os.environ.get("WORKLOADGUARD_SYNC_TARGET_PORT", "55439"))
ENV = os.environ.copy()
ENV["WG_SOURCE_PORT"] = str(SOURCE_PORT)
ENV["WG_TARGET_PORT"] = str(TARGET_PORT)
COMPOSE = [
    "docker",
    "compose",
    "--project-name",
    "workloadguard-incremental-sync-it",
    "-f",
    str(PROOF / "docker-compose.yml"),
]
SOURCE_DSN = (
    f"postgres://postgres:postgres@127.0.0.1:{SOURCE_PORT}/workloadguard"
)
TARGET_DSN = (
    f"postgres://postgres:postgres@127.0.0.1:{TARGET_PORT}/workloadguard"
)


def command(
    args: list[str], *, capture: bool = False, check: bool = True
) -> subprocess.CompletedProcess[str]:
    print("+", " ".join(args), flush=True)
    return subprocess.run(
        args,
        cwd=ROOT,
        env=ENV,
        text=True,
        check=check,
        stdout=subprocess.PIPE if capture else None,
        stderr=subprocess.PIPE if capture else None,
    )


def compose(
    *args: str, capture: bool = False, check: bool = True
) -> subprocess.CompletedProcess[str]:
    return command([*COMPOSE, *args], capture=capture, check=check)


def psql(service: str, sql: str) -> str:
    return compose(
        "exec",
        "-T",
        service,
        "psql",
        "-U",
        "postgres",
        "-d",
        "workloadguard",
        "-v",
        "ON_ERROR_STOP=1",
        "-Atc",
        sql,
        capture=True,
    ).stdout.strip()


def sync_args(run_id: str, *, reconcile: bool = True) -> list[str]:
    args = [
        str(BINARY),
        "mirror",
        "sync",
        "--source",
        SOURCE_DSN,
        "--target",
        TARGET_DSN,
        "--source-schema",
        "sync_source",
        "--source-table",
        "items",
        "--target-schema",
        "sync_target",
        "--watermark-column",
        "updated_at",
        "--lookback-seconds",
        "0",
        "--run-id",
        run_id,
        "--json",
    ]
    if reconcile:
        args.append("--reconcile-deletes")
    return args


def require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def main() -> int:
    command(["cargo", "build", "--locked", "--quiet"])
    try:
        compose("up", "-d", "--wait")
        psql(
            "source",
            "CREATE SCHEMA sync_source; "
            "CREATE TABLE sync_source.items ("
            "id bigint PRIMARY KEY, payload text NOT NULL, "
            "updated_at timestamptz NOT NULL DEFAULT clock_timestamp()); "
            "CREATE INDEX items_updated_at_idx ON sync_source.items(updated_at); "
            "INSERT INTO sync_source.items (id,payload) "
            "VALUES (1,'one'),(2,'two'),(3,'three');",
        )

        first = json.loads(command(sync_args("sync-1"), capture=True).stdout)
        require(first["target_preparation"]["target_created"], "target was not created")
        require(first["sync"]["rows_staged"] == 3, "initial sync did not stage 3 rows")
        require(first["sync"]["rows_deleted"] == 0, "initial sync deleted rows")
        first_cursor = psql(
            "destination",
            "SELECT next_watermark::text FROM workloadguard.incremental_sync_state;",
        )

        psql(
            "destination",
            "ALTER TABLE sync_target.items ADD CONSTRAINT reject_blocked "
            "CHECK (payload <> 'blocked');",
        )
        psql(
            "source",
            "SELECT pg_sleep(0.02); "
            "UPDATE sync_source.items SET payload='blocked', updated_at=clock_timestamp() "
            "WHERE id=2; "
            "INSERT INTO sync_source.items (id,payload) VALUES (4,'four'); "
            "DELETE FROM sync_source.items WHERE id=1;",
        )
        failed = command(sync_args("sync-2"), capture=True, check=False)
        require(failed.returncode != 0, "constraint failure unexpectedly succeeded")
        require(
            "reject_blocked" in failed.stderr,
            f"unexpected incremental failure: {failed.stderr}",
        )
        failed_cursor = psql(
            "destination",
            "SELECT next_watermark::text FROM workloadguard.incremental_sync_state;",
        )
        require(first_cursor == failed_cursor, "failed sync advanced the durable cursor")
        target_before_retry = psql(
            "destination",
            "SELECT string_agg(id::text || ':' || payload, ',' ORDER BY id) "
            "FROM sync_target.items;",
        )
        require(
            target_before_retry == "1:one,2:two,3:three",
            f"failed sync changed target rows: {target_before_retry}",
        )

        psql("destination", "ALTER TABLE sync_target.items DROP CONSTRAINT reject_blocked;")
        second = json.loads(command(sync_args("sync-2"), capture=True).stdout)["sync"]
        require(second["rows_staged"] == 2, "retry did not stage update and insert")
        require(second["rows_deleted"] == 1, "retry did not reconcile the deleted row")
        require(not second["replayed_run"], "first successful retry was marked replayed")

        source_rows = psql(
            "source",
            "SELECT string_agg(id::text || ':' || payload, ',' ORDER BY id) "
            "FROM sync_source.items;",
        )
        target_rows = psql(
            "destination",
            "SELECT string_agg(id::text || ':' || payload, ',' ORDER BY id) "
            "FROM sync_target.items;",
        )
        require(source_rows == target_rows, "source and target contents differ")

        replay = json.loads(command(sync_args("sync-2"), capture=True).stdout)["sync"]
        require(replay["replayed_run"], "completed run ID was not replayed")
        mismatch = command(sync_args("sync-2", reconcile=False), capture=True, check=False)
        require(mismatch.returncode != 0, "run ID accepted different delete setting")
        require(
            "different delete-reconciliation setting" in mismatch.stderr,
            f"unexpected replay mismatch error: {mismatch.stderr}",
        )

        third = json.loads(command(sync_args("sync-3"), capture=True).stdout)["sync"]
        require(third["rows_staged"] == 0, "no-change sync staged rows")
        require(third["rows_deleted"] == 0, "no-change sync deleted rows")
        print("incremental sync integration: PASS")
        return 0
    finally:
        compose("down", "-v", check=False)


if __name__ == "__main__":
    raise SystemExit(main())
