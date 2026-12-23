"""Generate fixtures locally or explicitly upload them to the Terraform source bucket."""
import argparse
import json
import re
import subprocess
import sys
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import asdict, dataclass, field
from datetime import date
from pathlib import Path
from time import perf_counter

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from scripts.synthetic import CATEGORIES, END, START, jobs


def source_target(pool_size):
    bucket = subprocess.check_output(
        ["terraform", "output", "-raw", "source_bucket_name"],
        cwd=Path(__file__).resolve().parents[1] / "infrastructure",
        text=True, stderr=subprocess.PIPE,
    ).strip()
    if not re.fullmatch(r"s3-object-management-source-[0-9a-f]{12}", bucket):
        raise ValueError("Unexpected Terraform source bucket")
    session = boto3.Session(profile_name="s3-object-management", region_name="eu-central-1")
    config = Config(max_pool_connections=pool_size,
                    retries={"mode": "standard", "total_max_attempts": 5})
    return session.client("s3", config=config), bucket


@dataclass
class Metrics:
    generated: int = 0
    generated_bytes: int = 0
    uploaded: int = 0
    uploaded_bytes: int = 0
    failed_uploads: int = 0
    generation_failures: int = 0
    errors: dict[str, str] = field(default_factory=dict)
    max_in_flight: int = 0
    duration_seconds: float = 0.0

    def report(self, dry_run):
        count = self.generated if dry_run else self.uploaded
        size = self.generated_bytes if dry_run else self.uploaded_bytes
        return dict(asdict(self), dry_run=dry_run,
                    objects_per_second=count / self.duration_seconds,
                    bytes_per_second=size / self.duration_seconds)


def process(job, target):
    body = job.payload()
    if target is not None:
        client, bucket = target
        try:
            client.put_object(Bucket=bucket, Key=job.key, Body=body,
                              ContentType=CATEGORIES[job.category].mime)
        except Exception as exc:
            # Avoid logging exception messages containing request details.
            error = type(exc).__name__
            if isinstance(exc, ClientError):
                error += " " + exc.response.get("Error", {}).get("Code", "Unknown")
            return len(body), error
    return len(body), None


def run(items, target=None, workers=10, max_in_flight=20):
    if min(workers, max_in_flight) < 1:
        raise ValueError("Concurrency must be positive")
    started = perf_counter()
    metrics = Metrics()
    pending = {}
    iterator = iter(items)
    with ThreadPoolExecutor(max_workers=workers) as executor:
        while True:
            while len(pending) < max_in_flight:
                job = next(iterator, None)
                if job is None:
                    break
                pending[executor.submit(process, job, target)] = job.key
                metrics.max_in_flight = max(metrics.max_in_flight, len(pending))
            if not pending:
                break
            done, _ = wait(pending, return_when=FIRST_COMPLETED)
            for future in done:
                key = pending.pop(future)
                try:
                    size, error = future.result()
                except Exception as exc:
                    metrics.generation_failures += 1
                    metrics.errors[key] = "generation " + type(exc).__name__
                else:
                    metrics.generated += 1
                    metrics.generated_bytes += size
                    if error:
                        metrics.failed_uploads += 1
                        metrics.errors[key] = "upload " + error
                    elif target is not None:
                        metrics.uploaded += 1
                        metrics.uploaded_bytes += size
                completed = metrics.generated + metrics.generation_failures
                if completed % 100 == 0:
                    print(f"Completed {completed}, uploaded {metrics.uploaded}, "
                          f"errors {len(metrics.errors)}", file=sys.stderr)
    metrics.duration_seconds = perf_counter() - started
    return metrics


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--dry-run", action="store_true", help="Local only (default)")
    mode.add_argument("--upload", action="store_true", help="Write to S3 (billable)")
    parser.add_argument("--total", type=int, default=10000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--start", type=date.fromisoformat, default=START)
    parser.add_argument("--end", type=date.fromisoformat, default=END)
    parser.add_argument("--workers", type=int, default=10)
    parser.add_argument("--max-in-flight", type=int, default=20)
    parser.add_argument("--pool-size", type=int, default=20)
    args = parser.parse_args(argv)
    if args.total < 0 or args.start > args.end:
        parser.error("Require nonnegative total and start <= end")
    if min(args.workers, args.max_in_flight, args.pool_size) < 1:
        parser.error("Concurrency settings must be positive")
    try:
        target = source_target(args.pool_size) if args.upload else None
    except Exception as exc:
        parser.exit(1, f"Upload setup failed ({type(exc).__name__})\n")
    items = jobs(args.total, args.seed, args.start, args.end)
    metrics = run(items, target, args.workers, args.max_in_flight)
    print(json.dumps(metrics.report(not args.upload), indent=2, sort_keys=True))
    return int(bool(metrics.errors))


if __name__ == "__main__":
    sys.exit(main())
