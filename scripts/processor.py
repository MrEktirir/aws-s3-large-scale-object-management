"""Shared classification rules and S3 ObjectCreated worker."""
import json
from urllib.parse import unquote_plus

import boto3
from botocore.exceptions import ClientError

CLASSES = {"orders": "restricted", "customers": "restricted",
           "financial-reports": "restricted", "logs": "internal",
           "product-images": "internal"}


def tags(level):
    return [{"Key": "classification", "Value": level}]


def process(s3, bucket, key):
    category = key.split("/")[0]
    level = CLASSES.get(category, "review")
    if category in ("orders", "customers"):
        try:
            obj = s3.get_object(Bucket=bucket, Key=key, Range="bytes=0-65535")
            record = json.loads(obj["Body"].read())
            if not isinstance(record, dict) or not record.get(category[:-1]):
                level = "review"
        except ValueError:
            level = "review"
    current = s3.get_object_tagging(Bucket=bucket, Key=key)["TagSet"]
    updated = [tag for tag in current if tag["Key"] != "classification"] + tags(level)
    if updated != current:
        s3.put_object_tagging(Bucket=bucket, Key=key, Tagging={"TagSet": updated})
    print(json.dumps({"result": level, "changed": updated != current}))
    return level


def consume(client, source, queue, url, wait=10):
    response = queue.receive_message(QueueUrl=url, WaitTimeSeconds=wait, MaxNumberOfMessages=1)
    for message in response.get("Messages", []):
        event = json.loads(message["Body"])
        if event.get("Event") != "s3:TestEvent":
            for record in event["Records"]:
                if record["s3"]["bucket"]["name"] != source or not record["eventName"].startswith("ObjectCreated:"):
                    raise ValueError("Unexpected event")
                try:
                    process(client, source, unquote_plus(record["s3"]["object"]["key"]))
                except ClientError as error:
                    code = error.response["Error"]["Code"]
                    print(json.dumps({"result": code}))
                    if code != "NoSuchKey":
                        raise
        queue.delete_message(QueueUrl=url, ReceiptHandle=message["ReceiptHandle"])


def notification_queue():
    import subprocess
    from scripts.listing_benchmark import ROOT
    url = subprocess.check_output(["terraform", "output", "-raw", "events_url"],
                                  cwd=ROOT / "infrastructure", text=True).strip()
    session = boto3.Session(profile_name="s3-object-management", region_name="eu-central-1")
    return session.client("sqs"), url


if __name__ == "__main__":
    from scripts.listing_benchmark import connect
    client, params = connect()
    queue, url = notification_queue()
    while True:
        consume(client, params["Bucket"], queue, url)
