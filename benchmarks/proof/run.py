#!/usr/bin/env python3
"""Reproducible source-protection benchmark for WorkloadGuard.

The harness runs pgbench against a source PostgreSQL instance while identical
postgres_fdw extraction work runs against a separate destination. It compares a
traffic-only baseline, conservative fixed concurrency, a tuned fixed level, and
the adaptive controller. Results include application TPS/p95/p99, analytical
throughput, deadline status, and a deterministic source/destination checksum.
"""

from __future__ import annotations

import argparse
import glob
import json
import re
import statistics
import subprocess
import sys
import time
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable


HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
COMPOSE = ["docker", "compose", "-f", str(HERE / "docker-compose.yml")]
RESULTS = HERE / "results"
GENERATED = HERE / "generated"
BINARY = ROOT / "target" / "debug" / "workloadguard"


def command(args: list[str], *, capture: bool = False, check: bool = True) -> subprocess.CompletedProcess[str]:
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
        "exec", "-T", service, "psql", "-U", "postgres", "-d", "workloadguard",
        "-v", "ON_ERROR_STOP=1", "-Atc", sql, capture=True,
    )
    return result.stdout.strip()


def percentile(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    position = (len(ordered) - 1) * q
    lo = int(position)
    hi = min(lo + 1, len(ordered) - 1)
    fraction = position - lo
    return ordered[lo] * (1.0 - fraction) + ordered[hi] * fraction


def parse_pgbench_logs(prefix: Path) -> list[float]:
    latencies_ms: list[float] = []
    for path_text in glob.glob(str(prefix) + "*"):
        path = Path(path_text)
        if not path.is_file():
            continue
        for line in path.read_text().splitlines():
            fields = line.split()
            if len(fields) >= 3:
                try:
                    latencies_ms.append(int(fields[2]) / 1000.0)
                except ValueError:
                    pass
    return latencies_ms


def parse_tps(output: str) -> float:
    matches = re.findall(r"tps = ([0-9.]+)", output)
    if not matches:
        raise RuntimeError(f"could not find TPS in pgbench output:\n{output}")
    return float(matches[-1])


def remove_logs(prefix: Path) -> None:
    for path_text in glob.glob(str(prefix) + "*"):
        Path(path_text).unlink(missing_ok=True)


def start_pgbench(token: str, clients: int, duration: int) -> tuple[subprocess.Popen[str], Path]:
    prefix = RESULTS / token
    remove_logs(prefix)
    args = [
        *COMPOSE, "exec", "-T", "source", "pgbench",
        "-U", "postgres", "-d", "workloadguard",
        "-c", str(clients), "-j", str(min(clients, 4)),
        "-T", str(duration), "-M", "prepared", "-l", "-r",
        f"--log-prefix=/results/{token}",
    ]
    print("+", " ".join(args), flush=True)
    process = subprocess.Popen(
        args, cwd=ROOT, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT
    )
    return process, prefix


def finish_pgbench(process: subprocess.Popen[str], prefix: Path) -> tuple[float, list[float], str]:
    output, _ = process.communicate()
    if process.returncode != 0:
        raise RuntimeError(f"pgbench failed ({process.returncode}):\n{output}")
    latencies = parse_pgbench_logs(prefix)
    if not latencies:
        raise RuntimeError(f"pgbench wrote no transaction latencies for {prefix.name}")
    return parse_tps(output), latencies, output


def write_config(name: str, minimum: int, initial: int, maximum: int) -> Path:
    GENERATED.mkdir(parents=True, exist_ok=True)
    path = GENERATED / f"{name}.yaml"
    path.write_text(
        f"""version: 1
source:
  connection: postgres://postgres:postgres@127.0.0.1:55432/workloadguard
  provider: postgres
  metrics:
    cpu_percent_query: "SELECT LEAST(100.0, count(*) FILTER (WHERE pid <> pg_backend_pid() AND state = 'active') * 7.0)::float8 FROM pg_stat_activity"
    replication_lag_seconds_query: "SELECT 0.0::float8"
destination:
  connection: postgres://postgres:postgres@127.0.0.1:55433/workloadguard
protection:
  cpu_target_percent: 50
  cpu_hard_limit_percent: 90
  max_replication_lag_seconds: 10
  max_extraction_connections: {maximum}
  max_metrics_age_seconds: 30
  fail_closed: true
  active_sessions_target: 8
  required_metrics: [cpu_percent, replication_lag_seconds]
execution:
  deadline_minutes: 5
  min_concurrency: {minimum}
  max_concurrency: {maximum}
  initial_concurrency: {initial}
  cooldown_seconds: 2
  metrics_interval_seconds: 1
  statement_timeout_seconds: 180
workloads:
  - name: events
    sql_file: ../sql/events.sql
    estimated_seconds_per_partition: 8
    immutable: true
    partitions:
      type: id_range
      start: 1
      end: 3000001
      step: 250000
profile:
  enabled: false
report:
  formats: [json]
  directory: ../results/runs
"""
    )
    return path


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
    application_transactions: int
    pipeline_seconds: float | None
    analytical_rows_per_second: float | None
    extraction_status: str | None
    completed_tasks: int | None
    allowed_concurrency_min: int | None
    allowed_concurrency_max: int | None
    checksum_ok: bool | None
    run_id: str | None


def traffic_only(label: str, repeat: int, clients: int, duration: int) -> Trial:
    process, prefix = start_pgbench(label, clients, duration)
    tps, latencies, _ = finish_pgbench(process, prefix)
    return Trial(
        strategy="traffic_only", repeat=repeat, application_tps=tps,
        application_p95_ms=percentile(latencies, 0.95),
        application_p99_ms=percentile(latencies, 0.99),
        application_transactions=len(latencies), pipeline_seconds=None,
        analytical_rows_per_second=None, extraction_status=None, completed_tasks=None,
        allowed_concurrency_min=None, allowed_concurrency_max=None,
        checksum_ok=None, run_id=None,
    )


def extraction_trial(
    strategy: str,
    repeat: int,
    config: Path,
    clients: int,
    duration: int,
    warmup: float,
    source_checksum: str,
) -> Trial:
    psql("destination", "TRUNCATE staging.events")
    token = f"{strategy}-r{repeat}-{int(time.time() * 1000)}"
    process, prefix = start_pgbench(token, clients, duration)
    time.sleep(warmup)
    if process.poll() is not None:
        output, _ = process.communicate()
        raise RuntimeError(f"pgbench did not survive the warmup period:\n{output}")
    run = command([str(BINARY), "--config", str(config), "run"], capture=True, check=False)
    if process.poll() is not None:
        output, _ = process.communicate()
        if process.returncode == 0:
            raise RuntimeError(
                "pgbench duration ended before extraction completed; increase --duration"
            )
        raise RuntimeError(f"pgbench failed during extraction ({process.returncode}):\n{output}")
    tps, latencies, _ = finish_pgbench(process, prefix)
    if run.returncode != 0:
        raise RuntimeError(f"WorkloadGuard failed for {strategy}:\n{run.stdout}")
    match = re.search(r"run ([0-9a-f-]+):", run.stdout)
    if not match:
        raise RuntimeError(f"could not find run id in output:\n{run.stdout}")
    run_id = match.group(1)
    print(f"WorkloadGuard run {run_id} completed for {strategy}")
    report_path = RESULTS / "runs" / run_id / "report.json"
    report = json.loads(report_path.read_text())
    finished = datetime.fromisoformat(report["finished_at"].replace("Z", "+00:00"))
    started = datetime.fromisoformat(report["started_at"].replace("Z", "+00:00"))
    seconds = (finished - started).total_seconds()
    rows = sum(r["rows_affected"] for r in report["task_results"] if not r["skipped_checkpointed"])
    decisions = [d["allowed_concurrency"] for d in report["decisions"]]
    destination_checksum = psql("destination", CHECKSUM_SQL.format(table="staging.events"))
    return Trial(
        strategy=strategy, repeat=repeat, application_tps=tps,
        application_p95_ms=percentile(latencies, 0.95),
        application_p99_ms=percentile(latencies, 0.99),
        application_transactions=len(latencies), pipeline_seconds=seconds,
        analytical_rows_per_second=rows / seconds if seconds > 0 else 0.0,
        extraction_status=report["status"], completed_tasks=report["completed_tasks"],
        allowed_concurrency_min=min(decisions) if decisions else None,
        allowed_concurrency_max=max(decisions) if decisions else None,
        checksum_ok=destination_checksum == source_checksum, run_id=run_id,
    )


def med(values: Iterable[float | int | None]) -> float:
    present = [float(v) for v in values if v is not None]
    return statistics.median(present) if present else 0.0


def summarize(trials: list[Trial], best_fixed: int, max_p99_increase: float, min_rate_ratio: float) -> dict:
    names = ["traffic_only", "fixed_conservative", "fixed_best", "adaptive"]
    summary: dict[str, dict] = {}
    for name in names:
        mine = [t for t in trials if t.strategy == name]
        summary[name] = {
            "runs": len(mine),
            "application_tps": med(t.application_tps for t in mine),
            "application_p95_ms": med(t.application_p95_ms for t in mine),
            "application_p99_ms": med(t.application_p99_ms for t in mine),
            "pipeline_seconds": med(t.pipeline_seconds for t in mine),
            "analytical_rows_per_second": med(t.analytical_rows_per_second for t in mine),
            "all_correct": all(t.checksum_ok is not False for t in mine),
            "all_completed": all(t.extraction_status in (None, "completed") for t in mine),
        }
    baseline_p99 = summary["traffic_only"]["application_p99_ms"]
    fixed_rate = summary["fixed_best"]["analytical_rows_per_second"]
    adaptive = summary["adaptive"]
    checks = {
        "correctness": adaptive["all_correct"] and adaptive["all_completed"],
        "application_p99": adaptive["application_p99_ms"] <= baseline_p99 * (1.0 + max_p99_increase),
        "analytical_throughput": adaptive["analytical_rows_per_second"] >= fixed_rate * min_rate_ratio,
    }
    return {
        "best_fixed_concurrency": best_fixed,
        "acceptance": {
            "max_p99_increase_over_traffic_only": max_p99_increase,
            "min_adaptive_throughput_ratio_vs_best_fixed": min_rate_ratio,
            "checks": checks,
            "passed": all(checks.values()),
        },
        "strategies": summary,
    }


def markdown(report: dict) -> str:
    lines = [
        "# WorkloadGuard proof benchmark", "",
        "| Strategy | App TPS | App p95 ms | App p99 ms | Pipeline s | Analytics rows/s | Correct |",
        "|---|---:|---:|---:|---:|---:|:---:|",
    ]
    labels = {
        "traffic_only": "Traffic only",
        "fixed_conservative": "Fixed conservative",
        "fixed_best": "Fixed best",
        "adaptive": "Adaptive",
    }
    for key, value in report["summary"]["strategies"].items():
        lines.append(
            f"| {labels[key]} | {value['application_tps']:.1f} | {value['application_p95_ms']:.2f} | "
            f"{value['application_p99_ms']:.2f} | {value['pipeline_seconds']:.2f} | "
            f"{value['analytical_rows_per_second']:.0f} | {'yes' if value['all_correct'] else 'NO'} |"
        )
    acceptance = report["summary"]["acceptance"]
    lines.extend(["", f"**Acceptance: {'PASS' if acceptance['passed'] else 'FAIL'}**", ""])
    for name, passed in acceptance["checks"].items():
        lines.append(f"- {'PASS' if passed else 'FAIL'}: {name.replace('_', ' ')}")
    lines.extend(["", "This local fixture does not reproduce Aurora shared storage or prove production savings.", ""])
    return "\n".join(lines)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--duration", type=int, default=30)
    parser.add_argument("--clients", type=int, default=8)
    parser.add_argument("--warmup", type=float, default=2.0)
    parser.add_argument("--best-fixed", type=int, default=2)
    parser.add_argument("--max-concurrency", type=int, default=4)
    parser.add_argument("--max-p99-increase", type=float, default=0.30)
    parser.add_argument("--min-rate-ratio", type=float, default=0.80)
    parser.add_argument("--keep", action="store_true")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.repeat < 1 or args.duration < 15 or args.clients < 1:
        raise SystemExit("repeat and clients must be positive; duration must be at least 15 seconds")
    RESULTS.mkdir(parents=True, exist_ok=True)
    GENERATED.mkdir(parents=True, exist_ok=True)
    command(["cargo", "build", "--locked", "--quiet"])
    compose("up", "-d", "--wait")
    try:
        compose("exec", "-T", "source", "pgbench", "-i", "-s", "10", "-U", "postgres", "-d", "workloadguard")
        source_checksum = psql("source", CHECKSUM_SQL.format(table="fixture_source.events"))
        configs = {
            "fixed_conservative": write_config("fixed-conservative", 1, 1, 1),
            "fixed_best": write_config("fixed-best", args.best_fixed, args.best_fixed, args.best_fixed),
            "adaptive": write_config("adaptive", 1, min(2, args.max_concurrency), args.max_concurrency),
        }
        trials: list[Trial] = []
        strategies = ["traffic_only", "fixed_conservative", "fixed_best", "adaptive"]
        for repeat in range(1, args.repeat + 1):
            order = strategies if repeat % 2 else list(reversed(strategies))
            for strategy in order:
                print(f"\n=== repeat {repeat}/{args.repeat}: {strategy} ===", flush=True)
                token = f"traffic-r{repeat}-{int(time.time() * 1000)}"
                if strategy == "traffic_only":
                    trials.append(traffic_only(token, repeat, args.clients, args.duration))
                else:
                    trials.append(extraction_trial(
                        strategy, repeat, configs[strategy], args.clients, args.duration,
                        args.warmup, source_checksum,
                    ))
        report = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "parameters": vars(args),
            "trials": [asdict(t) for t in trials],
            "summary": summarize(
                trials, args.best_fixed, args.max_p99_increase, args.min_rate_ratio
            ),
        }
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        json_path = RESULTS / f"proof-{stamp}.json"
        md_path = RESULTS / f"proof-{stamp}.md"
        json_path.write_text(json.dumps(report, indent=2) + "\n")
        md_path.write_text(markdown(report))
        print("\n" + markdown(report))
        print(f"wrote {json_path}")
        print(f"wrote {md_path}")
        return 0 if report["summary"]["acceptance"]["passed"] else 2
    finally:
        if not args.keep:
            compose("down", "-v", check=False)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        print("interrupted", file=sys.stderr)
        raise SystemExit(130)
