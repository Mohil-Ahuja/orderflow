from __future__ import annotations

import json
import random

from loadtest.harness import Results, Sample, make_order, parse_args, percentile, print_report


class TestPercentile:
    def test_returns_none_for_no_samples(self):
        assert percentile([], 95) is None

    def test_known_values_over_one_to_hundred(self):
        values = [float(n) for n in range(1, 101)]
        assert percentile(values, 50) == 50.0
        assert percentile(values, 90) == 90.0
        assert percentile(values, 99) == 99.0
        assert percentile(values, 100) == 100.0

    def test_clamps_at_the_bounds(self):
        values = [1.0, 2.0, 3.0]
        assert percentile(values, 0) == 1.0
        assert percentile(values, 100) == 3.0

    def test_single_sample_is_every_percentile(self):
        assert percentile([7.0], 50) == percentile([7.0], 99) == 7.0


class TestResults:
    def test_summary_of_an_empty_run_is_zeroed_not_an_error(self):
        summary = Results().summary()
        assert summary["requests"] == 0
        assert summary["error_rate"] == 0.0
        assert summary["latency_ms"]["p99"] is None

    def test_summary_computes_throughput_and_error_rate(self):
        results = Results(
            samples=[Sample(latency_ms=float(i), status=202, ok=True) for i in range(1, 91)]
            + [Sample(latency_ms=500.0, status=503, ok=False) for _ in range(10)],
            wall_seconds=2.0,
        )
        summary = results.summary()
        assert summary["requests"] == 100
        assert summary["errors"] == 10
        assert summary["error_rate"] == 0.1
        assert summary["throughput_rps"] == 50.0
        assert summary["status_counts"] == {"202": 90, "503": 10}
        assert summary["latency_ms"]["max"] == 500.0
        assert summary["latency_ms"]["p50"] < summary["latency_ms"]["p99"]

    def test_summary_is_json_serialisable(self):
        results = Results(samples=[Sample(1.0, 202, True)], wall_seconds=1.0)
        assert json.loads(json.dumps(results.summary()))["requests"] == 1

    def test_transport_failures_count_as_errors(self):
        results = Results(samples=[Sample(10.0, 0, False)], wall_seconds=1.0)
        summary = results.summary()
        assert summary["errors"] == 1
        assert summary["status_counts"] == {"0": 1}


class TestPayloadGeneration:
    def test_orders_match_the_api_schema(self):
        payload = make_order(random.Random(0))
        assert payload["customer_id"].startswith("cust-")
        assert 1 <= len(payload["items"]) <= 3
        for item in payload["items"]:
            assert item["quantity"] >= 1
            assert item["unit_price_cents"] >= 0

    def test_generation_is_reproducible_for_a_seed(self):
        assert make_order(random.Random(42)) == make_order(random.Random(42))


class TestCli:
    def test_defaults(self):
        args = parse_args([])
        assert args.url == "http://localhost:8000"
        assert args.concurrency == 25
        assert args.rps is None

    def test_open_loop_flags_parse(self):
        args = parse_args(["--rps", "250", "--duration", "5", "--wait-drain", "30"])
        assert args.rps == 250.0
        assert args.duration == 5.0
        assert args.wait_drain == 30.0

    def test_report_prints_percentiles_and_drain(self, capsys):
        summary = Results(samples=[Sample(5.0, 202, True)], wall_seconds=1.0).summary()
        summary["drain"] = {"drained": True, "drain_seconds": 1.2, "peak_depth_observed": 40}
        print_report(summary, {"url": "http://x", "mode": "closed loop x1"})
        out = capsys.readouterr().out
        assert "p99" in out
        assert "throughput" in out
        assert "peak queue depth" in out
