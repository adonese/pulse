#!/usr/bin/env python3
"""Benchmark bin/pulse over HTTP with a fresh database per scenario."""

import argparse
import json
import os
import platform
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--extended",
        action="store_true",
        help="one million ticks against 10,000 rules on a fresh database",
    )
    options = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    pulse, loadgen = root / "bin/pulse", root / "bin/loadgen"
    token = "local-load-test-token-not-for-production"
    cases = [
        ("hot_symbol_1000_rules", "idle", 1_000, 30_000),
        ("hot_symbol_10000_rules", "idle", 10_000, 60_000),
        ("alert_fanout", "crossings", 20, 12_000),
        ("duplicate_replay", "duplicates", 10, 6_000),
    ]
    if options.extended:
        cases = [("hot_symbol_10000_rules_extended", "idle", 10_000, 1_000_000)]
    output = {
        "environment": {
            "platform": platform.platform(),
            "logical_cpus_visible": os.cpu_count(),
            "GOMAXPROCS": 2,
            "storage": "temporary directory, bbolt sync enabled",
            "tested_at_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        },
        "cases": [],
    }
    for name, scenario, rules, ticks in cases:
        with tempfile.TemporaryDirectory(prefix="pulse-benchmark-") as directory:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                port = sock.getsockname()[1]
            url = f"http://127.0.0.1:{port}"
            env = {key: value for key, value in os.environ.items() if not key.startswith("PULSE_")}
            env.update(
                PULSE_ADDR=f"127.0.0.1:{port}",
                PULSE_DATA=str(Path(directory) / "pulse.db"),
                PULSE_API_TOKEN=token,
                PULSE_FEED="manual",
                GOMAXPROCS="2",
            )
            with open(Path(directory) / "server.log", "wb") as log:
                process = subprocess.Popen([str(pulse)], env=env, stdout=log, stderr=log)
                try:
                    deadline = time.monotonic() + 10
                    while True:
                        try:
                            with urllib.request.urlopen(url + "/readyz", timeout=1) as response:
                                if response.status == 200:
                                    break
                        except OSError:
                            pass
                        if process.poll() is not None or time.monotonic() > deadline:
                            raise RuntimeError((Path(directory) / "server.log").read_text())
                        time.sleep(0.025)
                    args = [
                        str(loadgen),
                        "-url",
                        url,
                        "-scenario",
                        scenario,
                        "-rules",
                        str(rules),
                        "-ticks",
                        str(ticks),
                        "-workers",
                        "4",
                        "-symbols",
                        "1",
                        "-batch",
                        "256",
                    ]
                    run = subprocess.run(
                        args, check=False, env=env, capture_output=True, text=True, timeout=240
                    )
                    if run.returncode:
                        raise RuntimeError(f"{name}: {run.stderr}\n{run.stdout}")
                    result = json.loads(run.stdout)
                    result["name"] = name
                    result["database_bytes"] = os.path.getsize(Path(directory) / "pulse.db")
                    output["cases"].append(result)
                    print(
                        f"{name}  {result['accepted_ticks_per_second']:.0f} ticks/s",
                        file=sys.stderr,
                        flush=True,
                    )
                finally:
                    process.terminate()
                    try:
                        process.wait(timeout=15)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
    print(json.dumps(output, indent=2))


if __name__ == "__main__":
    main()
