import threading
import unittest
from unittest.mock import Mock, call

from botocore.exceptions import ClientError

from scripts import listing_benchmark as bench


class ListingTests(unittest.TestCase):
    def test_manual_tokens_and_partial_page(self):
        client = Mock()
        client.list_objects_v2.side_effect = [
            dict(IsTruncated=True, NextContinuationToken="opaque+/=",
                 Contents=[dict(Key=str(i), Size=1) for i in range(1000)],
                 ResponseMetadata={"RetryAttempts": 2}),
            dict(IsTruncated=False, Contents=[dict(Key="last", Size=7)],
                 ResponseMetadata={"RetryAttempts": 0})]
        result = bench.listing("A", client, {"Bucket": "demo"})
        self.assertEqual(client.list_objects_v2.call_args_list, [
            call(Bucket="demo", MaxKeys=1000),
            call(Bucket="demo", MaxKeys=1000, ContinuationToken="opaque+/=")])
        self.assertEqual(result["objects"], 1001)
        self.assertEqual(result["listed_bytes"], 1007)
        self.assertEqual(result["logical_requests"], 2)
        self.assertEqual(result["retries"], 2)

    def test_bad_tokens(self):
        for token in (None, "repeated"):
            client = Mock()
            client.list_objects_v2.return_value = dict(IsTruncated=True, NextContinuationToken=token)
            with self.assertRaises(ValueError):
                list(bench.manual(client, {}))

    def test_empty(self):
        client = Mock()
        client.list_objects_v2.return_value = {"IsTruncated": False}
        client.get_paginator.return_value.paginate.return_value = [{}]
        for method, calls in zip("ABC", [1, 1, 5]):
            result = bench.listing(method, client, {})
            self.assertEqual(result["objects"], 0)
            self.assertEqual(result["logical_requests"], calls)
            self.assertIsNone(result["retries"])

    def test_concurrent_prefixes(self):
        barrier = threading.Barrier(5, timeout=5)

        def paginate(Prefix, PaginationConfig):
            self.assertEqual(PaginationConfig, {"PageSize": 1000})
            barrier.wait()
            return [{"Contents": [{"Key": Prefix + "x", "Size": 1}]}]

        client = Mock()
        client.get_paginator.side_effect = lambda name: Mock(paginate=paginate)
        result = bench.listing("C", client, {})
        self.assertEqual(client.get_paginator.call_count, 5)
        self.assertEqual(result["categories"], dict.fromkeys(bench.COUNTS, 1))
        self.assertEqual(result["key_sha256"], bench.digest(n + "/x" for n in bench.COUNTS))

    def test_duplicates(self):
        client = Mock()
        client.get_paginator.return_value.paginate.return_value = [
            {"Contents": [{"Key": "orders/x", "Size": 1}]}] * 2
        row = bench.listing("B", client, {})
        self.assertEqual(row["duplicates"], 1)
        row.update(method="B", phase="timed", round=1, objects=10000,
                   categories=bench.COUNTS, listed_bytes=103668300)
        with self.assertRaises(ValueError):
            bench.validate(row, row["key_sha256"])

    def test_api_errors_propagate(self):
        client = Mock()
        error = ClientError({"Error": {"Code": "AccessDenied"}}, "ListObjectsV2")
        client.list_objects_v2.side_effect = error
        client.get_paginator.return_value.paginate.side_effect = error
        for method in "ABC":
            with self.assertRaises(ClientError):
                bench.listing(method, client, {})

    def test_statistics(self):
        rows = []
        for method, factor in zip("ABC", [2, 1, 1]):
            for duration in [1, 2, 3, 4, 5]:
                rows.append(dict(method=method, phase="timed", seconds=duration*factor,
                                 objects_per_second=10000/(duration*factor)))
            rows.extend([dict(method=method, phase="warmup", seconds=500),
                         dict(method=method, phase="memory", peak_python_bytes=789)])
        stats = bench.summarize(rows)["C"]
        self.assertEqual(stats["speedup"], 2)
        self.assertEqual(stats["mean_s"], 3)
        self.assertEqual(stats["median_s"], 3)
        self.assertEqual(stats["min_s"], 1)
        self.assertEqual(stats["max_s"], 5)
        self.assertEqual(stats["sample_sd_s"], 2.5**0.5)
        self.assertAlmostEqual(stats["mean_objects_per_second"], 4566.666666667)
        self.assertEqual(stats["peak_bytes"], 789)
