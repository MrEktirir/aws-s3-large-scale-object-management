"""Resume Inventory analysis and Batch jobs. Each invocation checks delivery once."""
import argparse
import csv
import hashlib
import io
import json
import subprocess
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import unquote_plus

import boto3
from botocore.exceptions import ClientError

from scripts.inventory import checksum, classify, csv_manifest, keys, read, require, rows
from scripts.listing_benchmark import ROOT, connect
from scripts.processor import tags
from scripts.synthetic import CATEGORIES, jobs

PRIVATE = ROOT / ".local-run"


def save(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2) + "\n")
    tmp.replace(path)


def completion(s3, inventory, source, prefix, selected):
    manifest = json.loads(read(s3, inventory, prefix + "/manifest.json"))
    seen = set()
    for part in manifest["Results"]:
        require(part["Bucket"] == inventory and part["Key"].startswith(prefix + "/"), "report path")
        body = read(s3, inventory, part["Key"])
        require(checksum(body) == part["MD5Checksum"], "report checksum")
        for record in csv.reader(io.StringIO(body.decode()), strict=True):
            key = unquote_plus(record[1])
            require(record[0] == source and record[3].lower() == "succeeded"
                    and key not in seen and key in selected, "unexpected or failed task")
            seen.add(key)
    require(seen == set(selected), "incomplete task report")


def job_request(account, inventory, role, action, operation, path, etag):
    arn = f"arn:aws:s3:::{inventory}"
    request = dict(AccountId=account, ConfirmationRequired=False, Priority=10, RoleArn=role,
                   Operation=operation,
                   Manifest=dict(Spec=dict(Format="S3BatchOperations_CSV_20180820",
                                           Fields=["Bucket", "Key"]),
                                 Location=dict(ObjectArn=f"{arn}/{path}", ETag=etag)),
                   Report=dict(Bucket=arn, Prefix=f"reports/{action}", Enabled=True,
                               Format="Report_CSV_20180820", ReportScope="AllTasks"))
    token = hashlib.sha256(json.dumps(request, sort_keys=True).encode()).hexdigest()
    return dict(request, ClientRequestToken=token)


def run_job(s3, control, account, inventory, source, role, action, operation, selected):
    body = csv_manifest(source, selected)
    path = f"manifests/{action}/{hashlib.sha256(body).hexdigest()}.csv"
    try:
        result = s3.put_object(Bucket=inventory, Key=path, Body=body, IfNoneMatch="*",
                               ContentType="text/csv", ServerSideEncryption="AES256")
    except ClientError as error:
        if error.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
            raise
        result = s3.get_object(Bucket=inventory, Key=path)
        require(result["Body"].read() == body, "existing manifest changed")
    request = job_request(account, inventory, role, action, operation, path, result["ETag"].strip('"'))
    checkpoint = PRIVATE / (request["ClientRequestToken"] + ".json")
    if not checkpoint.exists():
        save(checkpoint, {"id": control.create_job(**request)["JobId"]})
    job_id = json.loads(checkpoint.read_text())["id"]
    for _ in range(20):
        job = control.describe_job(AccountId=account, JobId=job_id)["Job"]
        status = job["Status"]
        counts = job.get("ProgressSummary", {})
        print(action, status, counts.get("NumberOfTasksSucceeded"), counts.get("NumberOfTasksFailed"))
        if status in {"Complete", "Failed", "Cancelled", "Paused", "Suspended"}:
            break
        time.sleep(15)
    else:
        raise SystemExit("Job pending. Resume with the same command.")
    save(PRIVATE / f"{job_id}.json", {"status": status, "tasks": counts.get("TotalNumberOfTasks"),
                                      "failed": counts.get("NumberOfTasksFailed"),
                                      "codes": [f["FailureCode"] for f in job.get("FailureReasons", [])]})
    require(status == "Complete" and counts["NumberOfTasksFailed"] == 0
            and counts["NumberOfTasksSucceeded"] == len(selected), "inspect job and failure report")
    completion(s3, inventory, source, f"reports/{action}/job-{job_id}", selected)


def verify(s3, bucket, classes, copied=False):
    listing = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket):
        for obj in page.get("Contents", []):
            listing[obj["Key"]] = obj
    require(listing.keys() == classes.keys(), "unexpected bucket contents")

    def check(job):
        obj = listing[job.key]
        body = job.payload()
        require(obj["Size"] == len(body) and obj["ETag"].strip('"') == checksum(body)
                and obj["StorageClass"] == "STANDARD", "object integrity")
        args = dict(Bucket=bucket, Key=job.key)
        require(s3.get_object_tagging(**args)["TagSet"] == tags(classes[job.key]), "tag mismatch")
        if copied:
            response = s3.get_object(**args)
            require(response["ContentType"] == CATEGORIES[job.category].mime
                    and response["ServerSideEncryption"] == "AES256"
                    and response["Body"].read() == body, "copy content or metadata mismatch")

    with ThreadPoolExecutor(10) as pool:
        for _ in pool.map(check, jobs(), buffersize=20):
            pass


def main(execute):
    s3, params = connect()
    source = params["Bucket"]
    outputs = json.loads(subprocess.check_output(["terraform", "output", "-json"],
                                                cwd=ROOT / "infrastructure"))
    inventory = outputs["inventory_bucket_name"]["value"]
    destination = outputs["destination_bucket_name"]["value"]
    for purpose, bucket in [("inventory", inventory), ("destination", destination)]:
        require(bucket == source.replace("-source-", f"-{purpose}-"), "Terraform output mismatch")
    prefix = f"inventory/{source}/daily/"
    manifest = max((k for k in keys(s3, inventory, prefix) if k.endswith("/manifest.json")), default=None)
    if not manifest:
        raise SystemExit("Pending AWS Inventory manifest. No jobs submitted.")
    classes = classify(rows(s3, source, inventory, manifest), source)
    PRIVATE.mkdir(exist_ok=True, mode=0o700)
    groups = {level: {k for k in classes if classes[k] == level} for level in sorted(set(classes.values()))}
    for level, selected in {**groups, "copy": classes}.items():
        (PRIVATE / f"{level}.csv").write_bytes(csv_manifest(source, selected))
    evidence = {"snapshot": manifest.split("/")[-2], "validated": len(classes),
                "classes": dict(Counter(classes.values()))}
    save(ROOT / "reports/inventory_validation.json", evidence)
    if not execute:
        return
    roles = outputs["batch_roles"]["value"]
    control = boto3.Session(profile_name="s3-object-management", region_name="eu-central-1").client("s3control")
    common = s3, control, params["ExpectedBucketOwner"], inventory, source
    require(set(keys(s3, source)) == classes.keys(), "source changed")
    for level, selected in groups.items():
        run_job(*common, roles["tag"], "tag", {"S3PutObjectTagging": {"TagSet": tags(level)}}, selected)
    verify(s3, source, classes)
    evidence["verified_source_tags"] = len(classes)
    save(ROOT / "reports/batch_validation.json", evidence)
    require(set(keys(s3, destination)) <= classes.keys(), "foreign destination keys")
    operation = {"S3PutObjectCopy": {"TargetResource": f"arn:aws:s3:::{destination}",
                                     "MetadataDirective": "COPY"}}
    run_job(*common, roles["copy"], "copy", operation, classes)
    verify(s3, destination, classes, copied=True)
    evidence["verified_copy_bytes_metadata_tags"] = len(classes)
    save(ROOT / "reports/batch_validation.json", evidence)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--execute", action="store_true", help="Submit billable tag and copy jobs")
    try:
        main(parser.parse_args().execute)
    except ClientError as exc:
        raise SystemExit(f"{exc.operation_name} {exc.response['Error']['Code']}") from None
