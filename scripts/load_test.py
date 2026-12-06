"""Submit echo jobs and measure their lifecycle through the public API."""

import argparse
import asyncio
import json
import math
from collections import Counter
from dataclasses import asdict, dataclass
from pathlib import Path
from time import perf_counter
from uuid import UUID, uuid4

import httpx


@dataclass
class Sample:
    request_started: float
    response_seen: float
    post_status: int | None = None
    job_id: str | None = None
    terminal_seen: float | None = None
    outcome: str = "unverified"
    detail: str | None = None


async def run_job(client, index, label, args, submissions, polls):
    message = f"taskflow-load:{label}:{index}"
    async with submissions:
        start = perf_counter()
        try:
            response = await client.post(
                "/jobs", json={"type": "echo", "payload": {"message": message}}
            )
        except httpx.RequestError as exc:
            # A connection or response timeout can hide a committed submission.
            return Sample(start, perf_counter(), detail=type(exc).__name__)

        sample = Sample(start, perf_counter(), response.status_code)
        if response.status_code != 202:
            sample.outcome = "rejected" if 400 <= response.status_code < 500 else "unverified"
            sample.detail = f"POST HTTP {response.status_code}"
            return sample
        try:
            sample.job_id = str(UUID(response.json()["id"]))
        except (ValueError, KeyError, TypeError, AttributeError):
            sample.detail = "HTTP 202 without a usable job ID"
            return sample

    try:
        async with asyncio.timeout(args.job_timeout):
            while True:
                await asyncio.sleep(args.poll_interval)
                async with polls:
                    try:
                        status = await client.get(f"/jobs/{sample.job_id}")
                    except httpx.RequestError as exc:
                        sample.detail = type(exc).__name__
                        continue
                if status.status_code != 200:
                    sample.detail = f"GET HTTP {status.status_code}"
                    continue
                try:
                    job = status.json()
                    if job["id"] != sample.job_id:
                        sample.detail = "GET returned a different job ID"
                        continue
                    state = job["status"]
                except (ValueError, KeyError, TypeError):
                    sample.detail = "Invalid GET response"
                    continue
                if state in ("succeeded", "failed"):
                    sample.terminal_seen = perf_counter()
                    sample.outcome = state
                    sample.detail = None
                    if state == "succeeded" and job.get("result") != {"message": message}:
                        sample.outcome = "invalid_result"
                        sample.detail = "Echo result did not match submission"
                    return sample
                sample.detail = f"Last observed state: {state}"
    except TimeoutError:
        sample.outcome = "timed_out"
        return sample


def percentiles(seconds):
    values = sorted(seconds)
    if not values:
        return {}
    return {
        f"p{p}": round(values[math.ceil(len(values) * p / 100) - 1] * 1000, 2)
        for p in (50, 95, 99)
    }


async def benchmark(args):
    submissions = asyncio.Semaphore(args.concurrency)
    polls = asyncio.Semaphore(args.poll_concurrency)
    connections = args.concurrency + args.poll_concurrency
    limits = httpx.Limits(max_connections=connections, max_keepalive_connections=connections)
    label = uuid4().hex
    async with httpx.AsyncClient(
        base_url=args.url, timeout=args.request_timeout, limits=limits, trust_env=False
    ) as client:
        (await client.get("/health/ready")).raise_for_status()
        started = perf_counter()
        samples = await asyncio.gather(*(
            run_job(client, index, label, args, submissions, polls)
            for index in range(args.jobs)
        ))
        elapsed = perf_counter() - started

    outcomes = Counter(sample.outcome for sample in samples)
    ids = [sample.job_id for sample in samples if sample.job_id]
    accepted = sum(sample.post_status == 202 for sample in samples)
    terminal = [sample for sample in samples if sample.terminal_seen is not None]
    submission_time = max(sample.response_seen for sample in samples) - started
    completion_time = max(
        (sample.terminal_seen - started for sample in terminal), default=0
    )
    all_terminal = accepted == len(set(ids)) == len(terminal) and not outcomes["unverified"]
    report = {
        "run_id": label,
        "requested": args.jobs,
        "accepted": accepted,
        "unique_job_ids": len(set(ids)),
        "terminal": len(terminal),
        "outcomes": dict(outcomes),
        "all_accepted_terminal": all_terminal,
        "post_latency_ms": percentiles(
            sample.response_seen - sample.request_started for sample in samples
            if sample.post_status == 202
        ),
        "completion_latency_ms": percentiles(
            sample.terminal_seen - sample.request_started for sample in terminal
        ),
        "submission_jobs_per_second": round(accepted / submission_time, 2),
        "completion_jobs_per_second": round(len(terminal) / completion_time, 2)
        if completion_time else 0,
        "total_seconds": round(elapsed, 3),
        "settings": {
            name: getattr(args, name) for name in (
                "url", "jobs", "concurrency", "poll_concurrency", "poll_interval",
                "request_timeout", "job_timeout",
            )
        },
    }
    if args.output:
        args.output.write_text(json.dumps({
            **report,
            "samples": [asdict(sample) for sample in samples],
        }, indent=2) + "\n")
    print(json.dumps(report, indent=2))
    return 0 if all_terminal and outcomes["succeeded"] == args.jobs else 1


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    parser.add_argument("--jobs", type=int, default=1000)
    parser.add_argument("--concurrency", type=int, default=32, help="Concurrent POST requests")
    parser.add_argument("--poll-concurrency", type=int, default=32, help="Concurrent status requests")
    parser.add_argument("--poll-interval", type=float, default=1, help="Seconds between polls per job")
    parser.add_argument("--request-timeout", type=float, default=10, help="HTTP timeout in seconds")
    parser.add_argument("--job-timeout", type=float, default=90, help="Seconds to track each accepted job")
    parser.add_argument("--output", type=Path, help="Write JSON including per-job outcomes and IDs")
    args = parser.parse_args()
    for name in ("jobs", "concurrency", "poll_concurrency", "poll_interval", "request_timeout", "job_timeout"):
        value = getattr(args, name)
        if not math.isfinite(value) or value <= 0:
            parser.error(f"--{name.replace('_', '-')} must be positive and finite")
    return args


if __name__ == "__main__":
    raise SystemExit(asyncio.run(benchmark(parse_args())))
