#!/usr/bin/env python3
"""Compare single-stream postgres_fdw and binary COPY under source traffic."""

from __future__ import annotations

import argparse
import glob
import json
import re
import statistics
import subprocess
import sys
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable


HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
PROOF = HERE.parent / "proof"
RESULTS = HERE / "results"
PGBENCH_RESULTS = PROOF / "results"
COMPOSE = ["docker", "compose", "-f", str(PROOF / "docker-compose.yml")]
BINARY = ROOT / "target" / "debug" / "workloadguard"
SOURCE_DSN = "postgres://postgres:postgres@127.0.0.1:55432/workloadguard"
TARGET_DSN = "postgres://postgres:postgres@127.0.0.1:55433/workloadguard"


def command(
    args: list[str], *, capture: bool = False, check: bool = True
) -> subprocess.CompletedProcess[str]:
    print("+", " ".join(args), flush=True)
    return subprocess.run(
        args,
        cwd=ROOT,
        text=True,
        check=check,
        stdout=subprocess.PIPE if capture else None,
        stderr=subprocess.STDOUT if capture else None,
    )


def compose(
    *args: str, capture: bool = False, check: bool = True
) -> subprocess.CompletedProcess[str]:
    return command([*COMPOSE, *args], capture=capture, check=check)


def psql(service: str, sql: str) -> str:
    result = compose(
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
    )
    return result.stdout.strip()


def percentile(values: list[float], quantile: float) -> float:
    ordered = sorted(values)
    if not ordered:
        raise RuntimeError("no application latency samples")
    position = (len(ordered) - 1) * quantile
    lower = int(position)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = position - lower
    return ordered[lower] * (1.0 - fraction) + ordered[upper] * fraction


def remove_logs(prefix: Path) -> None:
    for candidate in glob.glob(str(prefix) + "*"):
        Path(candidate).unlink(missing_ok=True)


def start_pgbench(token: str, clients: int, duration: int) -> tuple[subprocess.Popen[str], Path]:
    prefix = PGBENCH_RESULTS / token
    remove_logs(prefix)
    args = [
        *COMPOSE,
        "exec",
        "-T",
        "source",
        "pgbench",
        "-U",
        "postgres",
        "-d",
        "workloadguard",
        "-c",
        str(clients),
        "-j",
        str(min(clients, 4)),
        "-T",
        str(duration),
        "-M",
        "prepared",
        "-l",
        "-r",
        f"--log-prefix=/results/{token}",
    ]
    print("+", " ".join(args), flush=True)
    process = subprocess.Popen(
        args, cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT
    )
    return process, prefix


def finish_pgbench(process: subprocess.Popen[str], prefix: Path) -> tuple[float, float, float]:
    output, _ = process.communicate()
    if process.returncode != 0:
        raise RuntimeError(f"pgbench failed ({process.returncode}):\n{output}")
    tps_matches = re.findall(r"tps = ([0-9.]+)", output)
    if not tps_matches:
        raise RuntimeError(f"could not parse pgbench TPS:\n{output}")
    latencies: list[float] = []
    for candidate in glob.glob(str(prefix) + "*"):
        for line in Path(candidate).read_text().splitlines():
            fields = line.split()
            if len(fields) >= 3:
                try:
                    latencies.append(int(fields[2]) / 1000.0)
                except ValueError:
                    pass
    return (
        float(tps_matches[-1]),
        percentile(latencies, 0.95),
        percentile(latencies, 0.99),
    )


CHECKSUM_SQL = """
SELECT count(*)::text || '|' || min(id)::text || '|' || max(id)::text || '|' ||
       sum(hashtextextended(id::text || '|' || created_at::text || '|' || kind || '|' || payload::text, 0)::numeric)::text
FROM {table}
"""


@dataclass
class Trial:
    strategy: str
    repeat: int
    application_tps: float
    application_p95_ms: float
    application_p99_ms: float
    pipeline_seconds: float | None
    analytical_rows_per_second: float | None
    checksum_ok: bool | None


def run_transport(strategy: str, row_count: int) -> tuple[float, float]:
    started = time.perf_counter()
    if strategy == "fdw":
        psql(
            "destination",
            "BEGIN; TRUNCATE staging.events; "
            "INSERT INTO staging.events SELECT id, created_at, kind, payload "
            "FROM foreign_source.events; COMMIT;",
        )
    elif strategy == "binary_copy":
        result = command(
            [
                str(BINARY),
                "mirror",
                "copy",
                "--source",
                SOURCE_DSN,
                "--target",
                TARGET_DSN,
                "--source-schema",
                "fixture_source",
                "--source-table",
                "events",
                "--target-schema",
                "staging",
                "--target-table",
                "events",
                "--truncate-target",
                "--json",
            ],
            capture=True,
        )
        payload = json.loads(result.stdout)
        if payload["rows_copied"] != row_count:
            raise RuntimeError(
                f"binary COPY reported {payload['rows_copied']} rows; expected {row_count}"
            )
    else:
        raise ValueError(f"unknown transport {strategy}")
    seconds = time.perf_counter() - started
    return seconds, row_count / seconds


def trial(
    strategy: str,
    repeat: int,
    clients: int,
    duration: int,
    warmup: float,
    row_count: int,
    source_checksum: str,
) -> Trial:
    token = f"transport-{strategy}-r{repeat}-{int(time.time() * 1000)}"
    process, prefix = start_pgbench(token, clients, duration)
    time.sleep(warmup)
    if process.poll() is not None:
        output, _ = process.communicate()
        raise RuntimeError(f"pgbench stopped during warmup:\n{output}")
    pipeline_seconds: float | None = None
    rows_per_second: float | None = None
    checksum_ok: bool | None = None
    if strategy != "traffic_only":
        pipeline_seconds, rows_per_second = run_transport(strategy, row_count)
        if process.poll() is not None:
            output, _ = process.communicate()
            raise RuntimeError(
                "pgbench ended before the copy; increase --duration\n" + output
            )
        destination_checksum = psql(
            "destination", CHECKSUM_SQL.format(table="staging.events")
        )
        checksum_ok = destination_checksum == source_checksum
    app_tps, app_p95, app_p99 = finish_pgbench(process, prefix)
    return Trial(
        strategy=strategy,
        repeat=repeat,
        application_tps=app_tps,
        application_p95_ms=app_p95,
        application_p99_ms=app_p99,
        pipeline_seconds=pipeline_seconds,
        analytical_rows_per_second=rows_per_second,
        checksum_ok=checksum_ok,
    )


def median(values: Iterable[float | None]) -> float:
    present = [value for value in values if value is not None]
    return statistics.median(present) if present else 0.0


def summarize(
    trials: list[Trial], min_gain: float, max_p99_regression: float
) -> dict:
    strategies: dict[str, dict] = {}
    for name in ("traffic_only", "fdw", "binary_copy"):
        selected = [item for item in trials if item.strategy == name]
        strategies[name] = {
            "runs": len(selected),
            "application_tps": median(item.application_tps for item in selected),
            "application_p95_ms": median(item.application_p95_ms for item in selected),
            "application_p99_ms": median(item.application_p99_ms for item in selected),
            "pipeline_seconds": median(item.pipeline_seconds for item in selected),
            "analytical_rows_per_second": median(
                item.analytical_rows_per_second for item in selected
            ),
            "all_correct": all(item.checksum_ok is not False for item in selected),
        }
    fdw = strategies["fdw"]
    copy = strategies["binary_copy"]
    checks = {
        "correctness": fdw["all_correct"] and copy["all_correct"],
        "copy_throughput": copy["analytical_rows_per_second"]
        >= fdw["analytical_rows_per_second"] * (1.0 + min_gain),
        "copy_application_p99": copy["application_p99_ms"]
        <= fdw["application_p99_ms"] * (1.0 + max_p99_regression),
    }
    return {"strategies": strategies, "checks": checks, "passed": all(checks.values())}


def markdown(report: dict) -> str:
    labels = {
        "traffic_only": "Traffic only",
        "fdw": "postgres_fdw",
        "binary_copy": "Binary COPY",
    }
    lines = [
        "# WorkloadGuard transport experiment",
        "",
        "| Strategy | App TPS | App p95 ms | App p99 ms | Pipeline s | Rows/s | Correct |",
        "|---|---:|---:|---:|---:|---:|:---:|",
    ]
    for name, values in report["summary"]["strategies"].items():
        lines.append(
            f"| {labels[name]} | {values['application_tps']:.1f} | "
            f"{values['application_p95_ms']:.2f} | {values['application_p99_ms']:.2f} | "
            f"{values['pipeline_seconds']:.2f} | {values['analytical_rows_per_second']:.0f} | "
            f"{'yes' if values['all_correct'] else 'NO'} |"
        )
    lines.extend(
        [
            "",
            f"**Exploratory bar: {'PASS' if report['summary']['passed'] else 'FAIL'}**",
            "",
        ]
    )
    for name, passed in report["summary"]["checks"].items():
        lines.append(f"- {'PASS' if passed else 'FAIL'}: {name.replace('_', ' ')}")
    lines.extend(
        [
            "",
            "This is a local synthetic transport comparison, not an Aurora or production-savings claim.",
            "",
        ]
    )
    return "\n".join(lines)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--duration", type=int, default=60)
    parser.add_argument("--clients", type=int, default=8)
    parser.add_argument("--warmup", type=float, default=2.0)
    parser.add_argument("--min-copy-throughput-gain", type=float, default=0.10)
    parser.add_argument("--max-copy-p99-regression", type=float, default=0.05)
    parser.add_argument("--keep", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.repeat < 1 or args.duration < 15 or args.clients < 1 or args.warmup < 0:
        raise SystemExit(
            "repeat and clients must be positive; duration must be at least 15; warmup cannot be negative"
        )
    RESULTS.mkdir(parents=True, exist_ok=True)
    PGBENCH_RESULTS.mkdir(parents=True, exist_ok=True)
    command(["cargo", "build", "--locked", "--quiet"])
    compose("up", "-d", "--wait")
    try:
        compose(
            "exec",
            "-T",
            "source",
            "pgbench",
            "-i",
            "-s",
            "10",
            "-U",
            "postgres",
            "-d",
            "workloadguard",
        )
        source_checksum = psql(
            "source", CHECKSUM_SQL.format(table="fixture_source.events")
        )
        row_count = int(source_checksum.split("|", 1)[0])
        trials: list[Trial] = []
        base_order = ["traffic_only", "fdw", "binary_copy"]
        for repeat in range(1, args.repeat + 1):
            order = base_order if repeat % 2 else list(reversed(base_order))
            for strategy in order:
                print(
                    f"\n=== repeat {repeat}/{args.repeat}: {strategy} ===", flush=True
                )
                trials.append(
                    trial(
                        strategy,
                        repeat,
                        args.clients,
                        args.duration,
                        args.warmup,
                        row_count,
                        source_checksum,
                    )
                )
        report = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "parameters": vars(args),
            "trials": [asdict(item) for item in trials],
            "summary": summarize(
                trials,
                args.min_copy_throughput_gain,
                args.max_copy_p99_regression,
            ),
        }
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        json_path = RESULTS / f"transport-{stamp}.json"
        markdown_path = RESULTS / f"transport-{stamp}.md"
        json_path.write_text(json.dumps(report, indent=2) + "\n")
        markdown_path.write_text(markdown(report))
        print("\n" + markdown(report))
        print(f"wrote {json_path}")
        print(f"wrote {markdown_path}")
        return 0 if report["summary"]["passed"] else 2
    finally:
        if not args.keep:
            compose("down", "-v", check=False)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        print("interrupted", file=sys.stderr)
        raise SystemExit(130)
