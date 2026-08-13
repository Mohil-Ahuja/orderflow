"""Load-testing harness.

Drives the service with simulated order traffic and reports throughput and
latency percentiles. Two arrival models:

* **Closed loop** (default) - ``--concurrency N`` virtual users, each sending
  the next request as soon as the previous one returns. Answers "what does this
  deployment do at N concurrent clients?"
* **Open loop** (``--rps R``) - requests are scheduled at a fixed arrival rate
  regardless of how fast the service answers, so a slowing service shows up as
  growing latency instead of self-throttling traffic. Answers "what happens at R
  orders/second?"

Percentiles are computed from every recorded sample (no reservoir sampling), so
the tail numbers are exact for the run.

Usage:
    python -m loadtest.harness --url http://localhost:8000 --concurrency 50 --duration 30
    python -m loadtest.harness --rps 500 --duration 60 --json results.json
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import random
import statistics
import time
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

import httpx

SKUS = [f"SKU-{n:04d}" for n in range(500)]


@dataclass
class Sample:
    latency_ms: float
    status: int
    ok: bool


@dataclass
class Results:
    samples: list[Sample] = field(default_factory=list)
    wall_seconds: float = 0.0
    started_at: float = 0.0

    @property
    def latencies(self) -> list[float]:
        return [s.latency_ms for s in self.samples]

    @property
    def status_counts(self) -> dict[str, int]:
        return dict(Counter(str(s.status) for s in self.samples))

    def summary(self) -> dict:
        total = len(self.samples)
        errors = sum(1 for s in self.samples if not s.ok)
        latencies = sorted(self.latencies)
        return {
            "requests": total,
            "errors": errors,
            "error_rate": round(errors / total, 5) if total else 0.0,
            "duration_seconds": round(self.wall_seconds, 3),
            "throughput_rps": round(total / self.wall_seconds, 2) if self.wall_seconds else 0.0,
            "latency_ms": {
                "min": _round(latencies[0]) if latencies else None,
                "mean": _round(statistics.fmean(latencies)) if latencies else None,
                "p50": _round(percentile(latencies, 50)),
                "p90": _round(percentile(latencies, 90)),
                "p95": _round(percentile(latencies, 95)),
                "p99": _round(percentile(latencies, 99)),
                "max": _round(latencies[-1]) if latencies else None,
            },
            "status_counts": self.status_counts,
        }


def _round(value: float | None) -> float | None:
    return round(value, 2) if value is not None else None


def percentile(sorted_values: list[float], pct: float) -> float | None:
    """Nearest-rank percentile over an already-sorted list."""
    if not sorted_values:
        return None
    if pct <= 0:
        return sorted_values[0]
    rank = math.ceil(pct / 100.0 * len(sorted_values))
    return sorted_values[min(len(sorted_values), max(1, rank)) - 1]


def make_order(rng: random.Random) -> dict:
    return {
        "customer_id": f"cust-{rng.randrange(10_000):05d}",
        "items": [
            {
                "sku": rng.choice(SKUS),
                "quantity": rng.randrange(1, 5),
                "unit_price_cents": rng.randrange(500, 20_000),
            }
            for _ in range(rng.randrange(1, 4))
        ],
    }


async def _send(client: httpx.AsyncClient, url: str, rng: random.Random, results: Results) -> None:
    started = time.perf_counter()
    try:
        response = await client.post(url, json=make_order(rng))
        latency_ms = (time.perf_counter() - started) * 1000
        results.samples.append(
            Sample(
                latency_ms=latency_ms, status=response.status_code, ok=response.status_code < 400
            )
        )
    except Exception:
        latency_ms = (time.perf_counter() - started) * 1000
        # 0 marks a transport-level failure (timeout, refused, reset).
        results.samples.append(Sample(latency_ms=latency_ms, status=0, ok=False))


async def run_closed_loop(
    base_url: str, concurrency: int, duration: float, timeout: float, seed: int
) -> Results:
    results = Results()
    deadline = time.perf_counter() + duration
    url = f"{base_url.rstrip('/')}/orders"
    limits = httpx.Limits(
        max_connections=concurrency * 2, max_keepalive_connections=concurrency * 2
    )

    async with httpx.AsyncClient(timeout=timeout, limits=limits) as client:

        async def user(user_id: int) -> None:
            rng = random.Random(seed + user_id)
            while time.perf_counter() < deadline:
                await _send(client, url, rng, results)

        results.started_at = time.time()
        started = time.perf_counter()
        await asyncio.gather(*(user(i) for i in range(concurrency)))
        results.wall_seconds = time.perf_counter() - started

    return results


async def run_open_loop(
    base_url: str, rps: float, duration: float, timeout: float, seed: int, max_inflight: int
) -> Results:
    results = Results()
    url = f"{base_url.rstrip('/')}/orders"
    interval = 1.0 / rps
    rng = random.Random(seed)
    # Bounds memory if the service stalls: without a cap, an unresponsive
    # service would let the scheduler queue unbounded pending requests.
    inflight = asyncio.Semaphore(max_inflight)
    limits = httpx.Limits(max_connections=max_inflight, max_keepalive_connections=max_inflight)

    async with httpx.AsyncClient(timeout=timeout, limits=limits) as client:
        tasks: set[asyncio.Task[None]] = set()

        async def fire() -> None:
            async with inflight:
                await _send(client, url, rng, results)

        results.started_at = time.time()
        started = time.perf_counter()
        scheduled = 0
        while True:
            now = time.perf_counter() - started
            if now >= duration:
                break
            # Absolute scheduling: sleeping `interval` each loop would let the
            # per-iteration overhead accumulate and drift below the target rate.
            target = scheduled * interval
            if target > now:
                await asyncio.sleep(target - now)
            task = asyncio.create_task(fire())
            tasks.add(task)
            task.add_done_callback(tasks.discard)
            scheduled += 1

        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        results.wall_seconds = time.perf_counter() - started

    return results


async def wait_for_drain(base_url: str, timeout: float) -> dict:
    """Poll /readyz until the queue empties: measures backlog burn-down."""
    url = f"{base_url.rstrip('/')}/readyz"
    started = time.perf_counter()
    peak = 0
    async with httpx.AsyncClient(timeout=10.0) as client:
        while time.perf_counter() - started < timeout:
            try:
                depth = (await client.get(url)).json().get("queue_depth", 0) or 0
            except Exception:
                depth = None
            if depth is not None:
                peak = max(peak, depth)
                if depth == 0:
                    return {
                        "drained": True,
                        "drain_seconds": round(time.perf_counter() - started, 3),
                        "peak_depth_observed": peak,
                    }
            await asyncio.sleep(0.25)
    return {"drained": False, "drain_seconds": None, "peak_depth_observed": peak}


def print_report(summary: dict, config: dict) -> None:
    lat = summary["latency_ms"]
    print("\n" + "=" * 62)
    print(" LOAD TEST RESULTS")
    print("=" * 62)
    print(f"  target              {config['url']}")
    print(f"  mode                {config['mode']}")
    print(f"  duration            {summary['duration_seconds']} s")
    print(f"  requests            {summary['requests']}")
    print(f"  throughput          {summary['throughput_rps']} req/s")
    print(f"  errors              {summary['errors']} ({summary['error_rate'] * 100:.3f}%)")
    print("-" * 62)
    print("  latency (ms)")
    for key in ("min", "mean", "p50", "p90", "p95", "p99", "max"):
        print(f"    {key:<6}            {lat[key]}")
    print("-" * 62)
    print("  status codes")
    for status, count in sorted(summary["status_counts"].items()):
        label = status if status != "0" else "transport error"
        print(f"    {label:<16}  {count}")
    if "drain" in summary:
        print("-" * 62)
        drain = summary["drain"]
        print(f"  backlog drained     {drain['drained']}")
        print(f"  drain time          {drain['drain_seconds']} s")
        print(f"  peak queue depth    {drain['peak_depth_observed']}")
    print("=" * 62 + "\n")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Order service load harness")
    parser.add_argument("--url", default="http://localhost:8000", help="Base URL of the service")
    parser.add_argument("--duration", type=float, default=15.0, help="Seconds to generate load")
    parser.add_argument("--concurrency", type=int, default=25, help="Closed-loop virtual users")
    parser.add_argument("--rps", type=float, help="Open-loop arrival rate (overrides closed loop)")
    parser.add_argument("--max-inflight", type=int, default=2000, help="Open-loop inflight cap")
    parser.add_argument("--timeout", type=float, default=10.0, help="Per-request timeout, seconds")
    parser.add_argument("--seed", type=int, default=1234, help="RNG seed for reproducible payloads")
    parser.add_argument("--json", type=Path, help="Write the summary to this JSON file")
    parser.add_argument("--csv", type=Path, help="Write raw per-request samples to this CSV file")
    parser.add_argument(
        "--wait-drain",
        type=float,
        default=0.0,
        help="After load stops, poll /readyz up to N seconds for the queue to empty",
    )
    return parser.parse_args(argv)


async def main_async(args: argparse.Namespace) -> int:
    mode = f"open loop @ {args.rps} rps" if args.rps else f"closed loop x{args.concurrency}"
    print(f"warming up against {args.url} ...")
    async with httpx.AsyncClient(timeout=5.0) as client:
        try:
            await client.get(f"{args.url.rstrip('/')}/healthz")
        except Exception as exc:
            print(f"service is not reachable at {args.url}: {exc}")
            return 2

    print(f"running {mode} for {args.duration}s")
    if args.rps:
        results = await run_open_loop(
            args.url, args.rps, args.duration, args.timeout, args.seed, args.max_inflight
        )
    else:
        results = await run_closed_loop(
            args.url, args.concurrency, args.duration, args.timeout, args.seed
        )

    summary = results.summary()
    summary["mode"] = mode
    if args.wait_drain > 0:
        summary["drain"] = await wait_for_drain(args.url, args.wait_drain)

    print_report(summary, {"url": args.url, "mode": mode})

    if args.json:
        args.json.parent.mkdir(parents=True, exist_ok=True)
        args.json.write_text(json.dumps(summary, indent=2), encoding="utf-8")
        print(f"summary written to {args.json}")
    if args.csv:
        args.csv.parent.mkdir(parents=True, exist_ok=True)
        lines = ["latency_ms,status,ok"]
        lines += [f"{s.latency_ms:.4f},{s.status},{int(s.ok)}" for s in results.samples]
        args.csv.write_text("\n".join(lines), encoding="utf-8")
        print(f"samples written to {args.csv}")

    return 0 if summary["errors"] == 0 else 1


def main(argv: list[str] | None = None) -> int:
    return asyncio.run(main_async(parse_args(argv)))


if __name__ == "__main__":
    raise SystemExit(main())
