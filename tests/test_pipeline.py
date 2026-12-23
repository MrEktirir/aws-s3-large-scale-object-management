import gzip
import io
import json
import unittest
from unittest.mock import Mock, patch

import boto3
from botocore.validate import validate_parameters

from scripts import batch, inventory, processor
from scripts.synthetic import jobs


class InventoryTests(unittest.TestCase):
    def test_schema_and_integrity_checks(self):
        # In-memory parser units only, never delivered or used as AWS evidence.
        prefix = "inventory/unit/daily/"
        data = gzip.compress(b'unit,orders%2Fa,10,STANDARD,SSE-S3,2026-01-01T00:00:00Z,abc\n')
        part = dict(key=prefix + "data/unit.gz", size=len(data), MD5checksum=inventory.checksum(data))
        schema = "Bucket, Key, Size, StorageClass, EncryptionStatus, LastModifiedDate, ETag"
        doc = dict(sourceBucket="unit", destinationBucket="arn:aws:s3:::test",
                   fileFormat="CSV", fileSchema=schema, files=[part])

        def parse(d, shard):
            raw = json.dumps(d).encode()
            with patch.object(inventory, "read", side_effect=[raw, inventory.checksum(raw).encode(), shard]):
                return list(inventory.rows(None, "unit", "test", prefix + "date/manifest.json"))

        self.assertEqual(parse(doc, data)[0]["Size"], "10")
        with self.assertRaisesRegex(ValueError, "schema"):
            parse(dict(doc, fileSchema="Key"), data)
        with self.assertRaisesRegex(ValueError, "corrupt"):
            parse(doc, data[:-1])

    def test_metadata_and_duplicates(self):
        j = next(jobs())
        row = dict(Bucket="unit", Key=j.key, Size=len(j.payload()), StorageClass="STANDARD",
                   EncryptionStatus="SSE-S3", ETag=inventory.checksum(j.payload()),
                   LastModifiedDate="2026-01-01T00:00:00Z")
        with self.assertRaisesRegex(ValueError, "duplicate"):
            inventory.classify([row, row], "unit")
        with self.assertRaisesRegex(ValueError, "metadata"):
            inventory.classify([dict(row, Size=0)], "unit")
        with self.assertRaisesRegex(ValueError, "incomplete"):
            inventory.classify([row], "unit")

    def test_csv_encoding(self):
        self.assertEqual(inventory.csv_manifest("unit", ["z", "a/b +"]),
                         b"unit,a/b%20%2B\nunit,z\n")


class BatchTests(unittest.TestCase):
    def test_sdk_shapes_and_idempotency(self):
        shape = boto3.Session()._session.get_service_model("s3control").operation_model("CreateJob").input_shape
        for operation in ({"S3PutObjectTagging": {"TagSet": processor.tags("internal")}},
                          {"S3PutObjectCopy": {"TargetResource": "arn:aws:s3:::target",
                                               "MetadataDirective": "COPY"}}):
            args = ("0"*12, "inventory", "arn:aws:iam::"+"0"*12+":role/unit",
                    "tag", operation, "input.csv", "a"*32)
            request = batch.job_request(*args)
            validate_parameters(request, shape)
            self.assertEqual(request, batch.job_request(*args))

    def test_completion(self):
        for status in ("succeeded", "failed"):
            data = f"source,key,,{status},200,,\n".encode()
            doc = {"Results": [dict(Bucket="inv", Key="results/unit", MD5Checksum=inventory.checksum(data))]}
            with patch.object(batch, "read", side_effect=[json.dumps(doc), data]):
                args = (None, "inv", "source", "results", {"key"})
                if status == "failed":
                    with self.assertRaises(ValueError):
                        batch.completion(*args)
                else:
                    batch.completion(*args)


class EventTests(unittest.TestCase):
    def test_retry_and_correction(self):
        client = Mock()
        client.get_object.side_effect = [{"Body": io.BytesIO(payload)}
                                         for payload in [b"{", b'{"order":"a"}', b'{"order":"a"}']]
        client.get_object_tagging.side_effect = [{"TagSet": current} for current in
                                                [[], processor.tags("review"), processor.tags("restricted")]]
        for expected in ["review", "restricted", "restricted"]:
            self.assertEqual(processor.process(client, "unit", "orders/a"), expected)
        self.assertEqual(client.put_object_tagging.call_count, 2)

    def test_failure_leaves_message(self):
        queue = Mock()
        event = {"Records": [{"eventName": "ObjectCreated:Put", "s3": {
            "bucket": {"name": "unit"}, "object": {"key": "orders%2Fa+b"}}}]}
        queue.receive_message.return_value = {"Messages": [{"Body": json.dumps(event), "ReceiptHandle": "unit"}]}
        with patch.object(processor, "process", side_effect=RuntimeError) as process:
            with self.assertRaises(RuntimeError):
                processor.consume(None, "unit", queue, "url")
            process.assert_called_once_with(None, "unit", "orders/a b")
        queue.delete_message.assert_not_called()


class FinalGateTests(unittest.TestCase):
    def test_missing_evidence_stops_before_aws(self):
        import tempfile
        from pathlib import Path
        from scripts import verify

        with tempfile.TemporaryDirectory() as folder, patch.object(verify, "ROOT", Path(folder)), \
                patch.object(verify, "connect") as connect:
            with self.assertRaisesRegex(ValueError, "Missing inventory_validation"):
                verify.main()
            connect.assert_not_called()
