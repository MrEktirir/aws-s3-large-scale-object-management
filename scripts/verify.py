"""Read-only final gate. Run after the event probe and both Batch stages."""
import json

from scripts.batch import verify
from scripts.inventory import require
from scripts.listing_benchmark import ROOT, connect
from scripts.processor import CLASSES, notification_queue
from scripts.synthetic import jobs


def main():
    reports = ROOT / "reports"
    for filename, fields in [
        ("inventory_validation.json", {"validated": 10000}),
        ("batch_validation.json", {"verified_source_tags": 10000,
                                   "verified_copy_bytes_metadata_tags": 10000}),
        ("event_validation.json", {"probe_removed": True}),
    ]:
        path = reports / filename
        require(path.exists(), f"Missing {filename}")
        report = json.loads(path.read_text())
        require(all(report.get(k) == v for k, v in fields.items()), f"Incomplete {filename}")
    client, params = connect()
    source = params["Bucket"]
    config = client.get_bucket_inventory_configuration(**params, Id="daily")["InventoryConfiguration"]
    require(config["IsEnabled"] and config["Schedule"]["Frequency"] == "Daily"
            and config["IncludedObjectVersions"] == "Current" and not config.get("Filter"),
            "Inventory configuration changed")
    queue, url = notification_queue()
    metrics = ["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible",
               "ApproximateNumberOfMessagesDelayed"]
    attrs = queue.get_queue_attributes(QueueUrl=url, AttributeNames=metrics)["Attributes"]
    require(all(int(attrs[k]) == 0 for k in metrics), "Inspect pending SQS deliveries")
    classes = {j.key: CLASSES[j.category] for j in jobs()}
    verify(client, source, classes)
    verify(client, source.replace("-source-", "-destination-"), classes, copied=True)
    print("Source tags and destination tags, metadata and payloads verified for 10,000 keys.")


if __name__ == "__main__":
    main()
