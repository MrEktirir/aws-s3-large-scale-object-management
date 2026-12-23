"""Run from the repository root with python -m scripts.listing_benchmark."""
import csv
import hashlib
import json
import re
import statistics
import subprocess
import sys
import time
import tracemalloc
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from scripts.synthetic import jobs

ROOT = Path(__file__).resolve().parents[1]
COUNTS = {"orders": 4000, "customers": 2000, "logs": 2500,
          "product-images": 1000, "financial-reports": 500}
EXPECTED = {"A": 10, "B": 10, "C": 11}
SIZE = 1000


def connect():
    bucket = subprocess.check_output(
        ["terraform", "output", "-raw", "source_bucket_name"],
        cwd=ROOT / "infrastructure", text=True, stderr=subprocess.PIPE).strip()
    if not re.fullmatch(r"s3-object-management-source-[0-9a-f]{12}", bucket):
        raise ValueError("Unexpected source output")
    session = boto3.Session(profile_name="s3-object-management", region_name="eu-central-1")
    profile = session._session.get_scoped_config()
    identity = session.client("sts").get_caller_identity()
    owner = profile["sso_account_id"]
    role = profile["sso_role_name"]
    if identity["Account"] != owner or not re.fullmatch(
            rf"arn:aws:sts::{owner}:assumed-role/AWSReservedSSO_{re.escape(role)}_[0-9a-f]+/[^/]+",
            identity["Arn"]):
        raise ValueError("Unexpected AWS identity")
    config = Config(max_pool_connections=20, retries={"mode": "standard", "total_max_attempts": 5})
    client = session.client("s3", config=config)
    return client, dict(Bucket=bucket, ExpectedBucketOwner=owner)


def manual(client, params):
    args = dict(params, MaxKeys=SIZE)
    seen = set()
    while True:
        page = client.list_objects_v2(**args)
        yield page
        if not page["IsTruncated"]:
            return
        token = page.get("NextContinuationToken")
        if not token or token in seen:
            raise ValueError("Missing or repeated continuation token")
        seen.add(token)
        args["ContinuationToken"] = token


def paginator(client, params):
    return client.get_paginator("list_objects_v2").paginate(
        **params, PaginationConfig={"PageSize": SIZE})


def collect(pages):
    objects, retries = [], []
    for page in pages:
        objects.extend((obj["Key"], obj["Size"]) for obj in page.get("Contents", []))
        retries.append(page.get("ResponseMetadata", {}).get("RetryAttempts"))
    return objects, retries


def digest(keys):
    return hashlib.sha256("\n".join(sorted(keys)).encode()).hexdigest()


def listing(method, client, params):
    if method == "C":
        def prefix(name):
            return collect(paginator(client, dict(params, Prefix=name + "/")))

        with ThreadPoolExecutor(max_workers=5) as pool:
            parts = list(pool.map(prefix, COUNTS))
    else:
        pages = manual if method == "A" else paginator
        parts = [collect(pages(client, params))]
    keys = [key for objects, _ in parts for key, _ in objects]
    retries = [n for _, attempts in parts for n in attempts]
    return dict(objects=len(keys), duplicates=len(keys) - len(set(keys)),
                listed_bytes=sum(size for objects, _ in parts for _, size in objects),
                categories=dict(Counter(key.partition("/")[0] for key in keys)),
                key_sha256=digest(keys), logical_requests=len(retries),
                retries=None if None in retries else sum(retries))


def validate(row, expected_digest):
    if (row["objects"] != 10000 or row["duplicates"] or row["categories"] != COUNTS
            or row["listed_bytes"] != 103668300 or row["key_sha256"] != expected_digest):
        raise ValueError(f"Dataset mismatch in {row['method']} {row['phase']} {row['round']}")


def benchmark(client, params):
    expected_digest = digest(j.key for j in jobs())
    runs = []
    schedule = [("warmup", "ABC"), *(("timed", order) for order in
                ("ABC", "BCA", "CAB", "ACB", "CBA")), ("memory", "ABC")]
    for index, (phase, order) in enumerate(schedule):
        for method in order:
            peak = seconds = None
            if phase == "memory":
                tracemalloc.start()
                try:
                    result = listing(method, client, params)
                    peak = tracemalloc.get_traced_memory()[1]
                finally:
                    tracemalloc.stop()
            else:
                start = time.perf_counter()
                result = listing(method, client, params)
                seconds = time.perf_counter() - start
            row = dict(method=method, phase=phase, round=index if phase == "timed" else 1,
                       seconds=seconds, objects_per_second=result["objects"]/seconds if seconds else None,
                       peak_python_bytes=peak, expected_requests=EXPECTED[method],
                       request_delta=result["logical_requests"] - EXPECTED[method], **result)
            validate(row, expected_digest)
            runs.append(row)
            print(phase, method, seconds, peak, result["logical_requests"], flush=True)
    return runs


def summarize(runs):
    summary = {}
    for method in EXPECTED:
        rows = [r for r in runs if r["method"] == method]
        measured = [r for r in rows if r["phase"] == "timed"]
        durations = [r["seconds"] for r in measured]
        summary[method] = dict(
            mean_s=statistics.mean(durations), median_s=statistics.median(durations),
            min_s=min(durations), max_s=max(durations), sample_sd_s=statistics.stdev(durations),
            mean_objects_per_second=statistics.mean(r["objects_per_second"] for r in measured),
            peak_bytes=next(r["peak_python_bytes"] for r in rows if r["phase"] == "memory"))
    for stats in summary.values():
        stats["speedup"] = summary["A"]["mean_s"] / stats["mean_s"]
    return summary


def execute():
    if tracemalloc.is_tracing():
        raise ValueError("Disable external memory tracing before benchmarking")
    client, params = connect()
    print("SSO identity verified. Starting read-only benchmark.", flush=True)
    runs = benchmark(client, params)
    return dict(region="eu-central-1", page_size=SIZE, expected_requests=EXPECTED,
                summary=summarize(runs), runs=runs)


def save_json(data):
    (ROOT / "reports" / "listing_benchmark.json").write_text(json.dumps(data, indent=2) + "\n")


def write_tables(data):
    runs, summary = data["runs"], data["summary"]
    folder = ROOT / "reports"
    with (folder / "listing_benchmark.csv").open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(runs[0]) + list(summary["A"]))
        writer.writeheader()
        for row in runs:
            writer.writerow({**row, "categories": json.dumps(row["categories"]),
                             **summary[row["method"]]})

    best = min(summary, key=lambda m: summary[m]["mean_s"])
    lines = [
        "# Source bucket listing benchmark", "",
        f"Method {best} had the shortest mean duration at {summary[best]['mean_s']:.3f} s.",
        "Five interleaved trials per method followed one warm-up each. "
        "Only timed trials contribute to the statistics below.", "",
        "| Method | Mean s | Median s | Min s | Max s | Sample SD s | Mean objects/s | Peak MiB | Speedup |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for method, stats in summary.items():
        lines.append(f"| {method} | {stats['mean_s']:.4f} | {stats['median_s']:.4f} | "
                     f"{stats['min_s']:.4f} | {stats['max_s']:.4f} | {stats['sample_sd_s']:.4f} | "
                     f"{stats['mean_objects_per_second']:,.1f} | {stats['peak_bytes']/2**20:.2f} | "
                     f"{stats['speedup']:.3f}× |")
    lines += [
        "", "## Method and expectations", "",
        "A uses manual continuation tokens. B uses one sequential Boto3 paginator. "
        "At 1,000 keys per page, both should need 10 requests. C uses five threads and "
        "independent paginators. Orders, customers, logs, product images and financial reports "
        "should require 4 + 2 + 3 + 1 + 1 = 11 requests. Concurrent requests can overlap, "
        "but the longest prefix still needs four sequential pages.", "",
        "All runs reuse one eu-central-1 client. Timings include enumeration, aggregation, "
        "duplicate detection and key hashing. Validation against the baseline and report writing "
        "occur outside timing. Speedup divides A’s mean duration by each mean duration. "
        "Throughput averages individual run rates. Peak Python allocations come from one separate "
        "tracemalloc run per method and exclude pre-existing allocations.", "",
        "## Validation and requests", "",
        "Every run matched 10,000 unique keys and 103,668,300 bytes. "
        "Counts were 4,000 orders, 2,000 customers, 2,500 logs, 1,000 product images and 500 financial reports.",
        f"The SHA-256 of sorted UTF-8 keys joined by LF matched the seed 42 dataset in every run "
        f"(`{runs[0]['key_sha256']}`).", "",
        f"Across all runs, {sum(r['logical_requests'] for r in runs)} logical LIST requests "
        f"were observed against 217 expected. {sum(r['request_delta'] != 0 for r in runs)} runs deviated. "
        "Each returned page counts once. SDK RetryAttempts counts additional attempts separately. "
        "Physical HTTP attempts were not directly instrumented. Blank CSV cells denote unavailable "
        "or inapplicable measurements.", "",
        "| Round | Method | Seconds | Objects/s | LIST | Expected | Retries |",
        "|---:|---|---:|---:|---:|---:|---:|"]
    for row in runs:
        if row["phase"] == "timed":
            retries = row["retries"] if row["retries"] is not None else "unknown"
            lines.append(f"| {row['round']} | {row['method']} | {row['seconds']:.4f} | "
                         f"{row['objects_per_second']:,.1f} | {row['logical_requests']} | "
                         f"{row['expected_requests']} | {retries} |")
    (folder / "listing_benchmark.md").write_text("\n".join(lines) + "\n")


if __name__ == "__main__":
    try:
        results = execute()
        save_json(results)
        write_tables(results)
    except (BotoCoreError, ClientError, subprocess.SubprocessError) as exc:
        sys.exit(f"Benchmark failed ({type(exc).__name__})")
