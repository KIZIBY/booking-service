#!/usr/bin/env python3
"""Benchmark карты мест до и после Redis: k6, несколько уровней нагрузки, 3 прогона.

    python3 bench/run.py
Результаты: bench/results.json и bench/results.md.
"""
import argparse
import json
import os
import platform
import statistics
import subprocess
import sys
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "tests"))
from common import create_event, start_stack  # noqa: E402

# 10 секций по 20 рядов и 25 мест: 5 000 мест, как в допущениях архитектуры.
HALL = [(f"S{i}", 20, 25, 150000) for i in range(10)]


def compose(*args, env=None, capture=False):
    return subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True, text=True,
                          env={**os.environ, **(env or {})},
                          stdout=subprocess.PIPE if capture else None).stdout


def stats():
    for _ in range(120):
        try:
            with urllib.request.urlopen("http://127.0.0.1:28080/stats", timeout=2) as response:
                return json.load(response)
        except OSError:
            time.sleep(1)
    raise RuntimeError("booking does not answer")


def seed(count=100):
    """100 мероприятий через Events: публикация, квота на весь зал, открытые продажи."""
    with ThreadPoolExecutor(10) as pool:
        return list(pool.map(lambda i: create_event(f"bench-{i:03}", HALL), range(count)))


def run_k6(rate, writes, events):
    done = subprocess.run(
        ["docker", "run", "--rm", "-i", "--network", "ticketing_default",
         "-e", f"RATE={rate}", "-e", f"WRITES={writes}", "-e", "EVENT_IDS=" + ",".join(events),
         "grafana/k6:latest",
         "run", "--quiet", "--log-output=none", "-"],
        input=(ROOT / "bench" / "seatmap.js").read_text(), text=True, capture_output=True)
    start = done.stdout.find("{")
    if start < 0:
        raise RuntimeError(done.stderr)
    return json.loads(done.stdout[start:])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rates", default="25,50,100,200,400")
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--writes", type=int, default=10)
    parser.add_argument("--append", action="store_true",
                        help="дописать к bench/results.json, а не начинать заново")
    args = parser.parse_args()

    start_stack({})
    events = seed()
    print(f"seeded {len(events)} events", flush=True)
    results = ROOT / "bench" / "results.json"
    rows = json.loads(results.read_text()) if args.append and results.exists() else []
    for cache in ("off", "on"):
        for rate in map(int, args.rates.split(",")):
            for run in range(1, args.runs + 1):
                # Каждый прогон с пустым кэшем и свежим процессом, прогрев внутри k6.
                compose("exec", "-T", "redis", "redis-cli", "flushall", capture=True)
                compose("up", "-d", "--force-recreate", "--no-deps", "booking",
                        env={"CACHE": cache}, capture=True)
                stats()
                time.sleep(2)
                metrics = run_k6(rate, args.writes, events)
                after = stats()
                duration = metrics["http_req_duration{scenario:reads}"]["values"]
                row = {
                    "cache": cache, "rate": rate, "run": run,
                    "rps": metrics["http_reqs{scenario:reads}"]["values"]["count"] / 30,
                    "p50": duration["p(50)"], "p95": duration["p(95)"], "p99": duration["p(99)"],
                    "failed": metrics["http_req_failed{scenario:reads}"]["values"]["rate"],
                    "dropped": metrics.get("dropped_iterations{scenario:reads}", {})
                                      .get("values", {}).get("count", 0),
                    # Счётчики сервиса включают 10 с прогрева.
                    "hits": after["hits"], "misses": after["misses"], "db_reads": after["db_reads"],
                }
                rows.append(row)
                print(json.dumps(row), flush=True)
                results.write_text(json.dumps(rows, indent=1))

    lines = ["| Кэш | Цель, RPS | Факт, RPS | p50, мс | p95, мс | p99, мс | Ошибки | Не отправлено | "
             "Hit rate | Чтений БД |", "|---|---|---|---|---|---|---|---|---|---|"]
    all_rates = sorted({r["rate"] for r in rows})
    for cache in ("off", "on"):
        for rate in all_rates:
            group = [r for r in rows if r["cache"] == cache and r["rate"] == rate]
            m = {k: statistics.median(r[k] for r in group)
                 for k in ("rps", "p50", "p95", "p99", "failed", "dropped", "hits", "misses", "db_reads")}
            looked = m["hits"] + m["misses"]
            hit = f"{100 * m['hits'] / looked:.1f} %" if looked else "-"
            lines.append(f"| {cache} | {rate} | {m['rps']:.0f} | {m['p50']:.1f} | {m['p95']:.1f} | "
                         f"{m['p99']:.1f} | {100 * m['failed']:.2f} % | {m['dropped']:.0f} | {hit} | "
                         f"{m['db_reads']:.0f} |")
    info = subprocess.run(["docker", "info", "--format", "{{.NCPU}} CPU, {{.MemTotal}} B"],
                          text=True, capture_output=True).stdout.strip()
    header = (f"Медианы по {args.runs} прогонам, 30 с замера после 10 с прогрева, {args.writes} записей/с.\n"
              f"Стенд: Docker VM {info}, хост {platform.machine()}; k6 на той же машине.\n\n")
    (ROOT / "bench" / "results.md").write_text(header + "\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
