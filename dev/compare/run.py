"""Compares Substantial with DBOS: the same workflows, in Python, on the same Postgres and on
SQLite, each engine in a process of its own, taking turns round after round.

    uv run --with dbos==3.9.0 dev/compare/run.py [--rounds 5] [--only postgres] [--part speed]

It starts a Postgres of its own in Docker, and removes it at the end. A time compares only within
one report, whose head gives the machine and its load. Substantial waits for the disk by
`fullfsync` on macOS, SQLite's own default, and so DBOS', does not.
"""

import argparse
import importlib.metadata
import json
import os
import platform
import secrets
import signal
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time
from collections import Counter
from pathlib import Path

ENGINE = Path(__file__).with_name("engine.py")
ENGINES = ("substantial", "dbos")
IMAGE = "postgres:18"
PORT = 39701
CONTAINER = "substantial-compare-postgres"
# Steps, bytes a step answers, runs one at a time, runs at once.
SPEED = [(10, 200, 15, 100), (100, 2048, 3, 20)]
MEASURES = {
    "run_ms": ("one run at a time, ms", "less"),
    "cpu_ms": ("processor per run, ms", "less"),
    "log_kib": ("database log per run, KiB", "less"),
    "runs_per_s": ("runs per second, all at once", "more"),
}
RUNS, STEPS = 20, 60
KILLED_AFTER_S = 1.0
WITHIN_S = 120.0


def psql(statement: str) -> str:
    return subprocess.run(
        ["docker", "exec", CONTAINER, "psql", "-U", "postgres", "-Atc", statement],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def start_postgres() -> None:
    options = ["--name", CONTAINER, "-e", "POSTGRES_PASSWORD=compare"]
    port = f"127.0.0.1:{PORT}:5432"
    subprocess.run(
        ["docker", "run", "-d", "--rm", *options, "-p", port, IMAGE],
        check=True,
        capture_output=True,
    )
    probe = ["docker", "exec", CONTAINER, "pg_isready", "-h", "127.0.0.1", "-U", "postgres"]
    deadline = time.monotonic() + 60
    while subprocess.run(probe, capture_output=True).returncode != 0:
        if time.monotonic() > deadline:
            raise SystemExit("Postgres did not start in 60 s")
        time.sleep(0.2)


def fresh(database: str, folder: str) -> str:
    """An empty database, so no round pays for the rows of the last."""
    name = f"compare_{secrets.token_hex(4)}"
    if database == "sqlite":
        return f"sqlite:{folder}/{name}.db"
    psql(f"CREATE DATABASE {name}")
    return f"postgresql://postgres:compare@127.0.0.1:{PORT}/{name}"


def engine(*args: object) -> list[str]:
    return [sys.executable, str(ENGINE), *map(str, args)]


def speed(database: str, rounds: int, folder: str) -> None:
    for scenario in SPEED:
        steps, size, _, many = scenario
        got: dict[str, list[dict]] = {name: [] for name in ENGINES}
        # § mpyp0pt7h@4w049
        for r in range(rounds):
            for name in ENGINES if r % 2 == 0 else reversed(ENGINES):
                command = engine("speed", name, fresh(database, folder), *scenario)
                done = subprocess.run(command, capture_output=True, text=True, timeout=600)
                if done.returncode != 0:
                    raise SystemExit(f"{name} failed:\n{done.stderr[-3000:]}")
                got[name].append(json.loads(done.stdout.splitlines()[-1]))
        # § end mpyp0pt7h
        print(f"\n### {database}, {steps} steps of {size} bytes, then {many} runs at once\n")
        print("| | Substantial | DBOS | ratio |\n|---|---|---|---|")
        # § mpyp0pt7h.a@91t0r
        for key, (what, better) in MEASURES.items():
            ours, theirs = ([m[key] for m in got[name]] for name in ENGINES)
            if ours[0] is None:
                continue
            a, b = statistics.median(ours), statistics.median(theirs)
            ratio = a / b if better == "less" else b / a
            cells = [
                f"{statistics.median(v):.1f} ({min(v):.1f} to {max(v):.1f})" for v in (ours, theirs)
            ]
            verdict = f"{ratio:.1f}x behind" if ratio >= 1 else f"{1 / ratio:.1f}x ahead"
            print(f"| {what} | {cells[0]} | {cells[1]} | {verdict} |", flush=True)


def killed(database: str, name: str, folder: str, *, restarted: bool) -> str:
    """A worker killed in the middle of its runs, then started again, or never while another one is
    alive: what became of the runs."""
    url = fresh(database, folder)
    journal = Path(folder) / f"{secrets.token_hex(4)}.journal"
    journal.touch()
    workers: list[subprocess.Popen] = []

    def serve(worker: str, runs: int) -> subprocess.Popen:
        command = engine("serve", name, url, worker, journal, STEPS, runs)
        worker_process = subprocess.Popen(command, stdout=subprocess.PIPE, text=True)
        workers.append(worker_process)
        if worker_process.stdout.readline().strip() != "serving":
            raise SystemExit(f"{name} did not serve")
        return worker_process

    try:
        first = serve("first", RUNS)
        # Once the first holds the runs, or it would serve some of them.
        if not restarted:
            serve("other", 0)
        time.sleep(KILLED_AFTER_S)
        first.send_signal(signal.SIGKILL)
        first.wait()
        if " end" in journal.read_text():
            raise SystemExit("a run ended before the kill")
        started = time.monotonic()
        if restarted:
            serve("first", 0)
        while True:
            lines = Counter(journal.read_text().splitlines())
            ended = sum(line.endswith(" end") for line in lines)
            took = time.monotonic() - started
            if ended == RUNS or took > WITHIN_S:
                break
            time.sleep(0.05)
    finally:
        for worker_process in workers:
            worker_process.kill()
            worker_process.wait()
    again = sum(n - 1 for n in lines.values())
    when = f"all in {took:.1f} s" if ended == RUNS else f"{ended} of {RUNS} in {WITHIN_S:.0f} s"
    return f"{when}, {again} steps run again"


def failures(database: str, folder: str) -> None:
    print(f"\n### {database}, a worker killed with {RUNS} runs of {STEPS} steps in progress\n")
    print("| | Substantial | DBOS |\n|---|---|---|")
    for restarted, what in ((True, "started again"), (False, "never, another one alive")):
        cells = [killed(database, name, folder, restarted=restarted) for name in ENGINES]
        print(f"| {what} | {cells[0]} | {cells[1]} |", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--only", choices=["postgres", "sqlite"])
    parser.add_argument("--part", choices=["speed", "failures"])
    args = parser.parse_args()
    databases = [args.only] if args.only else ["postgres", "sqlite"]
    # § mpyp0pt7h.b@ct6er
    versions = {name: importlib.metadata.version(name) for name in ENGINES}
    print(
        f"Substantial {versions['substantial']}, DBOS {versions['dbos']}, "
        f"Python {platform.python_version()}, SQLite {sqlite3.sqlite_version}, {IMAGE}, "
        f"{platform.system()} {platform.machine()}, {os.cpu_count()} processors, "
        f"load {os.getloadavg()[0]:.0f}, {args.rounds} rounds",
        flush=True,
    )
    # § end mpyp0pt7h.b
    with tempfile.TemporaryDirectory() as folder:
        if "postgres" in databases:
            start_postgres()
        try:
            for database in databases:
                if args.part != "failures":
                    speed(database, args.rounds, folder)
                if args.part != "speed":
                    failures(database, folder)
        finally:
            if "postgres" in databases:
                subprocess.run(["docker", "rm", "-f", CONTAINER], capture_output=True)
            print(f"\nload at the end {os.getloadavg()[0]:.0f}")


if __name__ == "__main__":
    main()
