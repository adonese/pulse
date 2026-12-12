#!/usr/bin/env python3
"""Check restart, replay and stream resumption against a local Pulse process."""

import argparse
import concurrent.futures
import json
import os
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", default="bin/pulse")
    parser.add_argument("--traders", action="store_true", help="also check 200 users and 2,000 stream symbols")
    args = parser.parse_args()
    binary = str(Path(args.binary).resolve())
    token = "local-verification-token-never-use-in-production"
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    url = f"http://127.0.0.1:{port}"
    assertions = []

    def check(ok, label):
        if not ok:
            raise AssertionError(label)
        assertions.append(label)

    def request(method, path, body=None, auth=True):
        data = None if body is None else json.dumps(body).encode()
        headers = {"Content-Type": "application/json"}
        if auth:
            headers["Authorization"] = f"Bearer {token}"
        req = urllib.request.Request(url + path, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                raw = r.read()
                return r.status, json.loads(raw) if raw else None
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read())

    with tempfile.TemporaryDirectory(prefix="pulse-verification-") as directory:
        env = {key: value for key, value in os.environ.items() if not key.startswith("PULSE_")}
        env.update(
            PULSE_ADDR=f"127.0.0.1:{port}",
            PULSE_API_TOKEN=token,
            PULSE_MAX_INSTRUMENTS="4096",
            PULSE_DATA=str(Path(directory) / "pulse.db"),
            PULSE_FEED="manual",
        )
        log_path = Path(directory) / "service.log"
        process = None

        def start():
            nonlocal process
            with log_path.open("ab") as log:
                process = subprocess.Popen([binary], env=env, stdout=log, stderr=log)
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    raise RuntimeError("service exited during startup: " + log_path.read_text())
                try:
                    if request("GET", "/readyz", auth=False)[0] == 200:
                        return
                except (OSError, urllib.error.URLError):
                    pass
                time.sleep(0.025)
            raise TimeoutError("service did not become ready")

        def crash_restart():
            process.kill()
            process.wait(timeout=5)
            start()

        def tick(i, price, second):
            return {
                "id": f"fixture-{i}",
                "source": "fixture",
                "instrument": "BTC/USD",
                "price": str(price),
                "time": f"2026-12-12T08:12:{second:02d}Z",
                "sequence": i,
            }

        try:
            start()
            check(
                request("GET", "/v1/status", auth=False)[0] == 401,
                "operator API rejects missing bearer token",
            )
            rule = {
                "name": "Cross 101",
                "instrument": "BTC/USD",
                "kind": "cross_up",
                "threshold": "101",
                "mode": "edge",
            }
            check(request("PUT", "/v1/rules/crash-cross", rule)[0] == 200, "rule created")
            fixture = Path(__file__).resolve().parents[1] / "fixtures/crossings.ndjson"
            ticks = [json.loads(line) for line in fixture.read_text().splitlines()]
            status, result = request("POST", "/v1/ticks", {"ticks": ticks})
            check(
                status == 200 and result["accepted"] == 6 and result["alerts"] == 2,
                "same-second ticks and exact threshold crossings",
            )
            old_alerts = request("GET", "/v1/alerts")[1]["alerts"]
            conflict = dict(ticks[0], price="999")
            status, _ = request("POST", "/v1/ticks", {"ticks": [tick(7, 99, 4), conflict]})
            check(status == 409, "conflicting identity aborts the entire request")
            check(
                request("GET", "/v1/status")[1]["engine"]["accepted_ticks"] == 6,
                "conflicted batch made no partial progress",
            )
            crash_restart()
            check(
                request("GET", "/v1/alerts")[1]["alerts"] == old_alerts,
                "SIGKILL/restart preserves committed alert IDs and cursors",
            )
            _, result = request("POST", "/v1/ticks", {"ticks": ticks})
            check(
                result["duplicates"] == 6 and result["alerts"] == 0,
                "replayed inputs deduplicate after process death",
            )
            _, result = request("POST", "/v1/ticks", {"ticks": [tick(7, 100, 4), tick(8, 102, 5)]})
            check(
                result["accepted"] == 2 and result["alerts"] == 1 and result["last_cursor"] == 3,
                "failed batch identity remains reusable and cursor advances",
            )
            req = urllib.request.Request(
                url + "/v1/events",
                headers={"Authorization": f"Bearer {token}", "Last-Event-ID": "1"},
            )
            with urllib.request.urlopen(req, timeout=5) as stream:
                seen = []
                while len(seen) < 2:
                    line = stream.readline().decode()
                    if not line:
                        raise AssertionError("alert stream closed before both events arrived")
                    if line.startswith("data: "):
                        seen.append(json.loads(line[6:])["cursor"])
            check(seen == [2, 3], "SSE reconnect resumes committed journal after Last-Event-ID")
            request("POST", "/v1/ticks", {"ticks": [tick(9, 100, 6)]})
            payload = {"ticks": [tick(10, 103, 7)]}
            with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
                responses = list(
                    pool.map(lambda _: request("POST", "/v1/ticks", payload), range(16))
                )
            check(all(s == 200 for s, _ in responses), "concurrent retries all acknowledged")
            check(
                sum(r["accepted"] for _, r in responses) == 1
                and sum(r["duplicates"] for _, r in responses) == 15
                and sum(r["alerts"] for _, r in responses) == 1,
                "16 concurrent identical submissions create one alert",
            )
            crash_restart()
            check(
                request("GET", "/v1/status")[1]["engine"]["last_cursor"] == 4,
                "second crash preserves monotonic cursor",
            )
            if args.traders:
                verify_traders(request, check, crash_restart)
            print(
                json.dumps(
                    {"passed": True, "checks": len(assertions), "assertions": assertions}, indent=2
                )
            )
        finally:
            if process is not None and process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)


def verify_traders(request, check, crash_restart):
    users, per_user = 200, 10
    symbols = [f"EVAL:S{i}" for i in range(users * per_user)]

    def create(i):
        definition = {
            "name": "Cross 100",
            "symbols": [symbols[i]],
            "condition": {"left": {"price": {}}, "op": "crosses_above", "right": {"value": 100}},
        }
        status, body = request("POST", f"/users/u{i // per_user}/rules", definition, auth=False)
        if status != 201:
            raise AssertionError(f"rule {i} returned {status}: {body}")
        return body["rule_id"]

    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as pool:
        ids = list(pool.map(create, range(len(symbols))))
    check(len(set(ids)) == len(symbols), "2,000 distinct rules across 200 traders")

    durations = []
    for step in range(10):
        if step == 5:
            crash_restart()  # Restore the previous price before the next crossing.
        for offset in range(0, len(symbols), 250):
            ticks = [
                {"symbol": s, "price": 99 if step % 2 == 0 else 101,
                 "timestamp": f"2026-12-12T08:00:0{step}Z"}
                for s in symbols[offset:offset + 250]
            ]
            start = time.monotonic()
            status, body = request("POST", "/eval/ticks", {"ticks": ticks}, auth=False)
            durations.append(time.monotonic() - start)
            if status != 200 or body != {"accepted": len(ticks)}:
                raise AssertionError(f"tick batch returned {status}: {body}")

    seen = set()
    for user in range(users):
        status, body = request("GET", f"/users/u{user}/alerts", auth=False)
        if status != 200:
            raise AssertionError(f"alerts returned {status}: {body}")
        expected = {
            (ids[i], symbols[i], f"2026-12-12T08:00:0{step}Z")
            for i in range(user * per_user, (user + 1) * per_user)
            for step in range(1, 10, 2)
        }
        alerts = body["alerts"]
        actual = {(a["rule_id"], a["symbol"], a["triggered_at"]) for a in alerts}
        if actual != expected or len(alerts) != len(expected):
            raise AssertionError(f"wrong crossing history for trader {user}")
        seen.update(a["alert_id"] for a in alerts)
    check(len(seen) == 10000, "10,000 distinct trader alerts with exact timestamps across restart")
    check(max(durations) < 1, f"slowest of {len(durations)} local batches took {max(durations)*1000:.1f} ms")


if __name__ == "__main__":
    main()
