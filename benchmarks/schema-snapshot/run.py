#!/usr/bin/env python3
"""Exercise schema snapshot failure, durable state, and resume."""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path


HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
PROOF = HERE.parent / "proof"
BINARY = ROOT / "target" / "debug" / "workloadguard"
SOURCE_PORT = int(os.environ.get("WORKLOADGUARD_SCHEMA_SOURCE_PORT", "55436"))
TARGET_PORT = int(os.environ.get("WORKLOADGUARD_SCHEMA_TARGET_PORT", "55437"))
ENV = os.environ.copy()
ENV["WG_SOURCE_PORT"] = str(SOURCE_PORT)
ENV["WG_TARGET_PORT"] = str(TARGET_PORT)
COMPOSE = [
    "docker",
    "compose",
    "--project-name",
    "workloadguard-schema-snapshot-it",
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


def snapshot_args(chunk_rows: int = 25_000) -> list[str]:
    return [
        str(BINARY),
        "mirror",
        "schema-snapshot",
        "--source",
        SOURCE_DSN,
        "--target",
        TARGET_DSN,
        "--source-schema",
        "schema_source",
        "--target-schema",
        "schema_target",
        "--chunk-rows",
        str(chunk_rows),
        "--immutable-source",
        "--run-id",
        "schema-integration",
        "--json",
    ]


def require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def main() -> int:
    command(["cargo", "build", "--locked", "--quiet"])
    try:
        compose("up", "-d", "--wait")
        psql(
            "source",
            "CREATE SCHEMA schema_source; "
            "CREATE TABLE schema_source.a_lookup (code text NOT NULL, label text); "
            "INSERT INTO schema_source.a_lookup VALUES ('a','Alpha'),('b','Beta'); "
            "CREATE TABLE schema_source.z_events (id bigint PRIMARY KEY, payload text NOT NULL); "
            "INSERT INTO schema_source.z_events "
            "SELECT g, md5(g::text) FROM generate_series(1,100000) g; "
            "ANALYZE schema_source.a_lookup; ANALYZE schema_source.z_events;",
        )
        aliased_source = SOURCE_DSN.replace("127.0.0.1", "localhost")
        same_table = command(
            [
                str(BINARY),
                "mirror",
                "snapshot",
                "--source",
                SOURCE_DSN,
                "--target",
                aliased_source,
                "--source-schema",
                "schema_source",
                "--source-table",
                "z_events",
                "--replace-existing",
                "--immutable-source",
            ],
            capture=True,
            check=False,
        )
        require(same_table.returncode != 0, "same physical table snapshot succeeded")
        require(
            "same physical database table" in same_table.stderr,
            f"unexpected same-table error: {same_table.stderr}",
        )
        source_rows = psql("source", "SELECT count(*) FROM schema_source.z_events;")
        require(source_rows == "100000", "same-table guard allowed source mutation")
        psql(
            "destination",
            "CREATE SCHEMA schema_target; "
            "CREATE TABLE schema_target.z_events "
            "(id bigint PRIMARY KEY, payload text NOT NULL, "
            "CONSTRAINT z_events_guard CHECK (id < 50000));",
        )

        failed = command(snapshot_args(), capture=True, check=False)
        require(failed.returncode != 0, "constrained target unexpectedly succeeded")
        require(
            "violates check constraint" in failed.stderr,
            f"unexpected failure: {failed.stderr}",
        )
        state = psql(
            "destination",
            "SELECT source_table || '|' || status || '|' || "
            "coalesce(rows_copied::text,'') "
            "FROM workloadguard.snapshot_tables "
            "WHERE run_id='schema-integration' ORDER BY source_table;",
        ).splitlines()
        require(
            state == ["a_lookup|completed|2", "z_events|failed|"],
            f"unexpected failure state: {state}",
        )
        partial_rows = psql(
            "destination", "SELECT count(*) FROM schema_target.z_events;"
        )
        require(partial_rows == "25000", f"unexpected partial row count: {partial_rows}")
        checkpoints = psql(
            "destination",
            "SELECT count(*) FROM workloadguard.copy_chunks "
            "WHERE run_id='schema-integration:schema_source:z_events';",
        )
        require(checkpoints == "1", f"unexpected checkpoint count: {checkpoints}")

        psql(
            "destination",
            "ALTER TABLE schema_target.z_events DROP CONSTRAINT z_events_guard;",
        )
        resumed = command(snapshot_args(), capture=True)
        report = json.loads(resumed.stdout)
        require(report["status"] == "completed", "resumed run did not complete")
        require(
            report["rows_copied_this_invocation"] == 100_000,
            "resume copied an unexpected row count",
        )
        require(
            report["tables"][0] == {
                "status": "skipped_completed",
                "table": "a_lookup",
            },
            "resume did not skip the completed streaming table",
        )

        source_checksum = psql(
            "source",
            "SELECT count(*) || '|' || min(id) || '|' || max(id) || '|' || "
            "sum(hashtextextended(id::text || '|' || payload,0)::numeric) "
            "FROM schema_source.z_events;",
        )
        target_checksum = psql(
            "destination",
            "SELECT count(*) || '|' || min(id) || '|' || max(id) || '|' || "
            "sum(hashtextextended(id::text || '|' || payload,0)::numeric) "
            "FROM schema_target.z_events;",
        )
        require(source_checksum == target_checksum, "source and target checksums differ")

        no_op = json.loads(command(snapshot_args(), capture=True).stdout)
        require(
            no_op["rows_copied_this_invocation"] == 0,
            "completed schema run was not a zero-copy no-op",
        )
        mismatch = command(snapshot_args(50_000), capture=True, check=False)
        require(mismatch.returncode != 0, "changed manifest unexpectedly resumed")
        require(
            "different source or table manifest" in mismatch.stderr,
            f"unexpected manifest error: {mismatch.stderr}",
        )
        print("schema snapshot integration: PASS")
        return 0
    finally:
        compose("down", "-v", check=False)


if __name__ == "__main__":
    raise SystemExit(main())
