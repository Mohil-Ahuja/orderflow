"""End-to-end check of the harness: it must drive a real HTTP server over a
real socket and produce sane throughput/latency numbers."""

from __future__ import annotations

import socket
import threading
import time

import httpx
import pytest
import uvicorn

from app.config import Settings
from app.main import create_app
from loadtest.harness import main, run_closed_loop, run_open_loop, wait_for_drain


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture(scope="module")
def live_server():
    port = free_port()
    settings = Settings(
        backend="memory",
        instance_id="loadtest",
        worker_concurrency=4,
        queue_max_size=5000,
        process_time_ms=1.0,
        process_time_jitter_ms=0.0,
        log_level="WARNING",
    )
    config = uvicorn.Config(create_app(settings), host="127.0.0.1", port=port, log_level="warning")
    server = uvicorn.Server(config)
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()

    base_url = f"http://127.0.0.1:{port}"
    deadline = time.perf_counter() + 15
    while time.perf_counter() < deadline:
        try:
            if httpx.get(f"{base_url}/healthz", timeout=1.0).status_code == 200:
                break
        except Exception:
            time.sleep(0.1)
    else:  # pragma: no cover - only on a broken environment
        pytest.fail("uvicorn did not start in time")

    yield base_url

    server.should_exit = True
    thread.join(timeout=10)


class TestClosedLoop:
    async def test_produces_successful_traffic_and_percentiles(self, live_server):
        results = await run_closed_loop(
            live_server, concurrency=8, duration=2.0, timeout=10.0, seed=1
        )
        summary = results.summary()

        assert summary["requests"] > 0
        assert summary["errors"] == 0
        assert summary["status_counts"] == {"202": summary["requests"]}
        assert summary["throughput_rps"] > 0
        latency = summary["latency_ms"]
        assert latency["p50"] <= latency["p95"] <= latency["p99"] <= latency["max"]
        assert 1.5 <= summary["duration_seconds"] <= 4.0


class TestOpenLoop:
    async def test_arrival_rate_is_close_to_the_target(self, live_server):
        target_rps = 200
        results = await run_open_loop(
            live_server, rps=target_rps, duration=2.0, timeout=10.0, seed=2, max_inflight=500
        )
        summary = results.summary()
        # Scheduling overhead means we allow a band rather than an exact rate.
        assert 0.6 * target_rps <= summary["throughput_rps"] <= 1.2 * target_rps
        assert summary["errors"] == 0


class TestDrain:
    async def test_wait_for_drain_reports_an_empty_queue(self, live_server):
        await run_closed_loop(live_server, concurrency=4, duration=1.0, timeout=10.0, seed=3)
        drain = await wait_for_drain(live_server, timeout=20.0)
        assert drain["drained"] is True
        assert drain["drain_seconds"] is not None


class TestCli:
    def test_cli_run_writes_json_and_csv(self, live_server, tmp_path, capsys):
        json_path = tmp_path / "summary.json"
        csv_path = tmp_path / "samples.csv"
        exit_code = main(
            [
                "--url",
                live_server,
                "--concurrency",
                "4",
                "--duration",
                "1",
                "--json",
                str(json_path),
                "--csv",
                str(csv_path),
            ]
        )
        assert exit_code == 0
        assert "LOAD TEST RESULTS" in capsys.readouterr().out

        import json as json_module

        summary = json_module.loads(json_path.read_text())
        assert summary["requests"] > 0
        assert summary["latency_ms"]["p99"] is not None

        rows = csv_path.read_text().strip().splitlines()
        assert rows[0] == "latency_ms,status,ok"
        assert len(rows) - 1 == summary["requests"]

    def test_cli_reports_an_unreachable_target(self, capsys):
        assert main(["--url", f"http://127.0.0.1:{free_port()}", "--duration", "1"]) == 2
        assert "not reachable" in capsys.readouterr().out
