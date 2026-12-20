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
ENV["READER_DSN"] = SOURCE_DSN = (
    f"postgres://postgres:postgres@127.0.0.1:{SOURCE_PORT}/workloadguard"
)
ENV["ANALYTICS_DSN"] = TARGET_DSN = (
    f"postgres://postgres:postgres@127.0.0.1:{TARGET_PORT}/workloadguard"
)
COMPOSE = [
    "docker",
    "compose",
    "--project-name",
    "workloadguard-incremental-sync-it",
    "-f",
    str(PROOF / "docker-compose.yml"),
]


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
        "--chunk-rows",
        "2",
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
        require(first["sync"]["chunks_completed"] == 2, "initial sync was not chunked")
        require(first["sync"]["rows_deleted"] == 0, "initial sync deleted rows")
        first_cursor = psql(
            "destination",
            "SELECT next_watermark::text FROM workloadguard.incremental_sync_state;",
        )

        psql(
            "destination",
            "ALTER TABLE sync_target.items ADD CONSTRAINT reject_five "
            "CHECK (id <> 5);",
        )
        psql(
            "source",
            "SELECT pg_sleep(0.02); "
            "UPDATE sync_source.items SET payload='two-updated', updated_at=clock_timestamp() "
            "WHERE id=2; "
            "SELECT pg_sleep(0.01); "
            "INSERT INTO sync_source.items (id,payload) VALUES (4,'four'); "
            "SELECT pg_sleep(0.01); "
            "INSERT INTO sync_source.items (id,payload) VALUES (5,'five'); "
            "DELETE FROM sync_source.items WHERE id=1;",
        )
        failed = command(sync_args("sync-2"), capture=True, check=False)
        require(failed.returncode != 0, "constraint failure unexpectedly succeeded")
        require(
            "reject_five" in failed.stderr,
            f"unexpected incremental failure: {failed.stderr}",
        )
        failed_cursor = psql(
            "destination",
            "SELECT next_watermark::text FROM workloadguard.incremental_sync_state;",
        )
        require(first_cursor != failed_cursor, "committed first chunk did not advance the cursor")
        checkpoint_count = psql(
            "destination",
            "SELECT count(*) FROM workloadguard.incremental_sync_chunks "
            "WHERE run_id='sync-2';",
        )
        require(checkpoint_count == "1", "failed run did not retain exactly one chunk")
        target_before_retry = psql(
            "destination",
            "SELECT string_agg(id::text || ':' || payload, ',' ORDER BY id) "
            "FROM sync_target.items;",
        )
        require(
            target_before_retry == "1:one,2:two-updated,3:three,4:four",
            f"failed sync did not preserve only its committed chunk: {target_before_retry}",
        )

        psql("destination", "ALTER TABLE sync_target.items DROP CONSTRAINT reject_five;")
        second = json.loads(command(sync_args("sync-2"), capture=True).stdout)["sync"]
        require(second["rows_staged"] == 3, "resumed run has the wrong staged total")
        require(second["chunks_completed"] == 2, "resumed run has the wrong chunk total")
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
            "different chunk or reconciliation settings" in mismatch.stderr,
            f"unexpected replay mismatch error: {mismatch.stderr}",
        )

        third = json.loads(command(sync_args("sync-3"), capture=True).stdout)["sync"]
        require(third["rows_staged"] == 0, "no-change sync staged rows")
        require(third["rows_deleted"] == 0, "no-change sync deleted rows")

        psql(
            "source",
            "INSERT INTO sync_source.items (id,payload,updated_at) "
            "SELECT g, 'adaptive-' || g, clock_timestamp() "
            "+ (g - 10) * interval '1 microsecond' FROM generate_series(10,19) g;",
        )
        adaptive_args = sync_args("sync-4", reconcile=False)
        adaptive_args[1:1] = ["--config", "config.example.yaml"]
        adaptive_args.extend(
            [
                "--adaptive",
                "--min-chunk-rows",
                "1",
                "--max-chunk-rows",
                "8",
                "--target-chunk-seconds",
                "100",
            ]
        )
        adaptive = json.loads(command(adaptive_args, capture=True).stdout)["sync"]
        require(adaptive["adaptive"], "adaptive run was not marked adaptive")
        require(adaptive["rows_staged"] == 10, "adaptive run missed inserted rows")
        require(adaptive["chunks_completed"] == 3, "adaptive run used unexpected chunks")
        requested = psql(
            "destination",
            "SELECT array_agg(requested_rows ORDER BY lower_watermark)::text "
            "FROM workloadguard.incremental_sync_chunks WHERE run_id='sync-4';",
        )
        require(requested == "{2,4,8}", f"chunk sizing did not adapt: {requested}")
        print("incremental sync integration: PASS")
        return 0
    finally:
        compose("down", "-v", check=False)


if __name__ == "__main__":
    raise SystemExit(main())
