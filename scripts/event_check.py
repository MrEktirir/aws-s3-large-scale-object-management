"""Submit one temporary malformed order and correct it after automatic rejection."""
import json
import time
from uuid import uuid4

from scripts.listing_benchmark import connect
from scripts.processor import notification_queue, consume


def probe(client, params):
    queue, url = notification_queue()
    args = dict(params, Key=f"orders/probe-{uuid4().hex}.json")
    condition = {"IfNoneMatch": "*"}
    evidence = []
    for body, expected in [(b"{", "review"), (b'{"order":"probe","items":[]}', "restricted")]:
        result = client.put_object(**args, **condition, Body=body, ContentType="application/json")
        condition = {"IfMatch": result["ETag"]}
        start = time.monotonic()
        while time.monotonic() - start < 90:
            consume(client, params["Bucket"], queue, url, 2)
            tags = client.get_object_tagging(**args)["TagSet"]
            if {"Key": "classification", "Value": expected} in tags:
                evidence.append({"observed": expected, "seconds": time.monotonic() - start})
                break
            time.sleep(2)
        else:
            raise TimeoutError("Missing automatic classification " + expected)
    client.delete_object(**args, **condition)
    return evidence


if __name__ == "__main__":
    print(json.dumps(probe(*connect())))
