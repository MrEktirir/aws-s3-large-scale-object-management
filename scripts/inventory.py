"""Read only AWS Inventory manifests and generate deterministic Batch CSV inputs."""
import csv
import gzip
import hashlib
import io
import json
from collections import Counter
from datetime import datetime
from urllib.parse import quote, unquote_plus

from scripts.listing_benchmark import COUNTS
from scripts.processor import CLASSES
from scripts.synthetic import jobs


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def checksum(data):
    return hashlib.md5(data, usedforsecurity=False).hexdigest()


def keys(s3, bucket, prefix=""):
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            yield item["Key"]


def read(s3, bucket, key):
    return s3.get_object(Bucket=bucket, Key=key)["Body"].read()


def rows(s3, source, inventory, manifest):
    prefix = f"inventory/{source}/daily/"
    require(manifest.startswith(prefix) and manifest.endswith("/manifest.json"), "manifest location")
    data = read(s3, inventory, manifest)
    expected = read(s3, inventory, manifest[:-4] + "checksum").decode().strip()
    require(checksum(data) == expected, "manifest checksum")
    doc = json.loads(data)
    require(doc["sourceBucket"] == source and doc["destinationBucket"] == f"arn:aws:s3:::{inventory}"
            and doc["fileFormat"] == "CSV", "manifest origin or format")
    schema = [s.strip() for s in doc["fileSchema"].split(",")]
    fields = {"Bucket", "Key", "Size", "StorageClass", "EncryptionStatus", "LastModifiedDate", "ETag"}
    require(set(schema) == fields and len(schema) == len(fields), "unexpected schema")
    for item in doc["files"]:
        require(item["key"].startswith(prefix + "data/"), "unexpected shard location")
        compressed = read(s3, inventory, item["key"])
        require(len(compressed) == item["size"] and checksum(compressed) == item["MD5checksum"],
                "corrupt inventory shard")
        with gzip.open(io.BytesIO(compressed), "rt", encoding="utf8", newline="") as stream:
            for values in csv.reader(stream, strict=True):
                yield dict(zip(schema, values, strict=True))


def classify(records, source):
    expected = {j.key: j for j in jobs()}
    result = {}
    total = 0
    for row in records:
        key = unquote_plus(row["Key"])
        require(row["Bucket"] == source and key in expected, "foreign or duplicate key")
        job = expected.pop(key)
        body = job.payload()
        require(row["StorageClass"] == "STANDARD" and row["EncryptionStatus"] == "SSE-S3"
                and int(row["Size"]) == len(body) and row["ETag"].strip('"') == checksum(body)
                and datetime.fromisoformat(row["LastModifiedDate"]).tzinfo is not None, "metadata mismatch")
        result[key] = CLASSES[job.category]
        total += len(body)
    require(not expected and total == 103668300 and
            Counter(k.split("/")[0] for k in result) == COUNTS, "incomplete dataset")
    return result


def csv_manifest(source, selected):
    return "".join(f"{source},{quote(key, safe='/')}\n" for key in sorted(selected)).encode()
