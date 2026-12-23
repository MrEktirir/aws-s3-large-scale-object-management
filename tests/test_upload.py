import csv
import io
import json
import tempfile
import threading
import unittest
from collections import Counter
from contextlib import chdir, redirect_stderr, redirect_stdout
from datetime import date
from pathlib import Path
from unittest.mock import Mock, patch

from botocore.exceptions import ClientError
from PIL import Image

from scripts import upload
from scripts.synthetic import CATEGORIES, END, START, Job, distribution, jobs


class Fixtures(unittest.TestCase):
    def test_distribution_and_keys(self):
        expected = {"orders": 4000, "customers": 2000, "logs": 2500,
                    "product-images": 1000, "financial-reports": 500}
        keys = set()
        counts = Counter()
        for job in jobs():
            counts[job.category] += 1
            keys.add(job.key)
            self.assertTrue(START <= job.day <= END)
            self.assertEqual(job.key.split("/")[:4],
                             [job.category, *job.day.isoformat().split("-")])
        self.assertEqual(counts, expected)
        self.assertEqual(len(keys), 10000)
        for total in range(101):
            amounts = distribution(total)
            self.assertEqual(sum(amounts.values()), total)
            for name, count in amounts.items():
                self.assertLess(abs(count - total * expected[name] / 10000), 1)

    def test_dates_and_seed(self):
        day = date(2024, 2, 29)
        self.assertTrue(all(j.day == day for j in jobs(20, start=day, end=day)))
        self.assertNotEqual(next(jobs()).payload(), next(jobs(seed=43)).payload())
        with self.assertRaises(ValueError):
            next(jobs(start=END, end=START))

    def test_formats_and_bounds(self):
        specs = {
            "orders": ("json", "application/json", 1024, 5000),
            "customers": ("json", "application/json", 512, 2000),
            "logs": ("log", "text/plain", 5120, 20000),
            "product-images": ("jpg", "image/jpeg", 20480, 100000),
            "financial-reports": ("csv", "text/csv", 10240, 50000),
        }
        for job in jobs(200):
            ext, mime, low, high = specs[job.category]
            self.assertTrue(job.key.endswith("." + ext))
            self.assertEqual(CATEGORIES[job.category].mime, mime)
            data = job.payload()
            self.assertTrue(low <= len(data) <= high)
            if ext == "json":
                self.assertIn(job.uid, json.loads(data).values())
            elif ext == "csv":
                rows = csv.reader(io.StringIO(data.decode()), strict=True)
                self.assertEqual(next(rows), ["report", "date", "line", "amount_cents"])
                for row in rows:
                    self.assertEqual(len(row), 4)
                    self.assertEqual(row[0], job.uid)
            elif ext == "log":
                for line in data.decode().splitlines():
                    self.assertRegex(line, rf"^{job.day}T\d\d:\d\d:\d\dZ INFO .*latency_ms=\d+$")
            else:
                with Image.open(io.BytesIO(data)) as image:
                    self.assertEqual(image.format, "JPEG")
                    image.load()


class Engine(unittest.TestCase):
    def test_reproducibility_and_concurrency(self):
        expected = {j.key: (j.payload(), CATEGORIES[j.category].mime) for j in jobs(60)}
        client = Mock()
        barrier = threading.Barrier(2, timeout=5)
        client.put_object.side_effect = lambda **kwargs: barrier.wait()
        result = upload.run(jobs(60), (client, "source"), workers=2, max_in_flight=2)
        self.assertEqual(result.errors, {})
        self.assertEqual(result.max_in_flight, 2)
        self.assertEqual(result.uploaded, 60)
        actual = {}
        for call in client.put_object.call_args_list:
            args = call.kwargs
            self.assertEqual(args["Bucket"], "source")
            actual[args["Key"]] = (args["Body"], args["ContentType"])
        self.assertEqual(actual, expected)

    def test_backpressure(self):
        # The producer may only advance when a worker finishes.
        permits = threading.BoundedSemaphore(3)
        def limited():
            for job in jobs(40):
                self.assertTrue(permits.acquire(blocking=False))
                yield job

        client = Mock()
        client.put_object.side_effect = lambda **kwargs: permits.release()
        result = upload.run(limited(), (client, "test"), workers=1, max_in_flight=3)
        self.assertEqual(result.max_in_flight, 3)
        self.assertEqual(result.uploaded, 40)

    def test_upload_error_and_metrics(self):
        items = list(jobs(20))
        total = sum(len(item.payload()) for item in items)
        def put(**args):
            if args["Key"] == items[0].key:
                raise ClientError({"Error": {"Code": "AccessDenied", "Message": "private"}},
                                  "PutObject")

        client = Mock()
        client.put_object.side_effect = put
        with patch.object(upload, "perf_counter", side_effect=[10, 12]):
            result = upload.run(items, (client, "source"))
        self.assertEqual(result.errors, {items[0].key: "upload ClientError AccessDenied"})
        self.assertEqual((result.generated, result.uploaded, result.failed_uploads), (20, 19, 1))
        self.assertEqual(result.generated_bytes, total)
        self.assertEqual(result.uploaded_bytes, total - len(items[0].payload()))
        self.assertEqual(result.duration_seconds, 2)
        self.assertEqual(result.report(False)["objects_per_second"], 9.5)
        self.assertEqual(result.report(False)["bytes_per_second"], result.uploaded_bytes / 2)

    def test_generation_failure(self):
        with patch.object(Job, "payload", side_effect=ValueError), redirect_stdout(io.StringIO()) as out:
            self.assertEqual(upload.main(["--dry-run", "--total", "1"]), 1)
        report = json.loads(out.getvalue())
        self.assertEqual(report["generation_failures"], 1)
        self.assertEqual(report["generated"], 0)
        self.assertIn(next(jobs(1)).key, report["errors"])

    def test_local_default(self):
        with (tempfile.TemporaryDirectory() as directory, chdir(directory),
              patch.object(upload, "source_target") as target,
              redirect_stdout(io.StringIO()) as out, redirect_stderr(io.StringIO()) as progress):
            self.assertEqual(upload.main(["--total", "200"]), 0)
            target.assert_not_called()
            self.assertEqual(list(Path(".").iterdir()), [])
        report = json.loads(out.getvalue())
        self.assertEqual(report["generated_bytes"], sum(len(j.payload()) for j in jobs(200)))
        self.assertEqual(report["uploaded_bytes"], 0)
        self.assertEqual(report["uploaded"], 0)
        self.assertEqual(len(progress.getvalue().splitlines()), 2)
        self.assertIn("Completed 200", progress.getvalue())

    @patch("scripts.upload.boto3.Session")
    @patch("scripts.upload.subprocess.check_output")
    def test_upload_configuration(self, output, session):
        output.return_value = "s3-object-management-source-0123456789ab"
        client, bucket = upload.source_target(20)
        self.assertEqual(bucket, output.return_value)
        self.assertEqual(output.call_args.args[0], ["terraform", "output", "-raw", "source_bucket_name"])
        session.assert_called_once_with(profile_name="s3-object-management", region_name="eu-central-1")
        config = session.return_value.client.call_args.kwargs["config"]
        self.assertEqual(config.max_pool_connections, 20)
        self.assertEqual(config.retries, {"mode": "standard", "total_max_attempts": 5})
        self.assertIs(client, session.return_value.client.return_value)
