# Large-scale object management on Amazon S3

A retailer needs to classify and copy existing data while processing new uploads. The business case includes 400,000 orders, 200,000 customers, 250,000 logs, 100,000 product images and 50,000 financial reports. This experiment runs **1% of that workload** in Frankfurt. It measures the smaller dataset directly. No million-object performance is inferred.

**Live evidence** covers deployment, 10,000 uploads, listing, daily Inventory configuration and an event-driven recovery test. Inventory delivery, actual classification of that report, Batch jobs, end-to-end verification and teardown remain open. No Batch job has been submitted.

## Architecture

```mermaid
flowchart LR
  G[Python generator] -->|bounded PUT| S[(Source)]
  S -->|ListObjectsV2| L[Listing benchmark]
  S -->|daily Inventory configured| I[(Inventory and reports)]
  I -.->|manifest and gzip CSV| P[Python validation and classification]
  P -.->|CSV manifests| I
  I -.-> T[Batch tagging role]
  T -.->|classification tag| S
  I -.-> C[Batch copy role]
  S -.-> C
  C -.-> D[(Destination)]
  T -.->|task reports| I
  C -.->|task reports| I
  S -->|ObjectCreated| Q[Encrypted SQS]
  Q --> W[Python consumer]
  W -->|tags only| S
  D -.-> V[Independent Python verification]
  S -.-> V
```

Solid edges show deployed paths. Dashed edges await AWS delivery or permissions. Terraform manages three private buckets, daily Inventory, delivery policy, SQS, notifications and the proposed Batch roles. All buckets use SSE-S3, enforced bucket ownership and all four public access blocks. Versioning and Object Lock are off. Keep state, plans, credentials, queue URLs, job identifiers and raw manifests private.

## Measured results

The live seed-42 run uploaded 10,000 objects totaling 103,668,300 bytes in 54.115 s (184.79 objects/s). All expected keys and sizes in aggregate matched, with SHA-256 and format checks on 15 samples. No upload failed. Local generation alone took 6.346 s.

| Listing approach | Mean seconds | Objects/s | Peak Python MiB | Requests |
|---|---:|---:|---:|---:|
| Manual tokens | 1.8276 | 5,483 | 4.24 | 10 |
| Sequential paginator | 1.8152 | 5,538 | 4.26 | 10 |
| Five concurrent prefixes | 1.2930 | 7,757 | 8.58 | 11 |

All 21 runs matched the canonical keys and bytes. Prefix concurrency took 29% less time than manual pagination with roughly twice the allocation peak. It requires a complete, disjoint prefix set. See the [methodology](reports/listing_benchmark.md), [JSON](reports/listing_benchmark.json) and [CSV](reports/listing_benchmark.csv).

## Reproduce from a fresh checkout

Use Python 3.14, Terraform (tested with 1.17.3), AWS CLI v2 and an authorized SSO profile named `s3-object-management` in `eu-central-1`. Run from the repository root. Keep the initialized Terraform directory and local state across all steps. Never initialize a replacement deployment to resume an existing one.

```bash
python3.14 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m pip check
.venv/bin/python -m unittest discover -s tests
aws sso login --profile s3-object-management
terraform -chdir=infrastructure init
terraform -chdir=infrastructure validate
```

Before every infrastructure operation verify the account and role privately against the intended profile. Review each plan for unexpected resources, changes or deletions. The initial storage-only stage prevents the bulk upload from creating 10,000 queue messages. On a new deployment only, run the following in order.

```bash
aws sts get-caller-identity --profile s3-object-management --region eu-central-1
terraform -chdir=infrastructure plan -target=aws_s3_bucket_public_access_block.storage -target=aws_s3_bucket_ownership_controls.storage -target=aws_s3_bucket_server_side_encryption_configuration.storage -out=storage.tfplan
terraform -chdir=infrastructure apply storage.tfplan
.venv/bin/python -m scripts.upload --dry-run
# Verify all three buckets are empty before this one-time upload.
.venv/bin/python -m scripts.upload --upload
.venv/bin/python -m scripts.listing_benchmark
```

Apply the full configuration next using the reviewed plan procedure below. A fresh deployment needs project-scoped IAM provisioning, S3, SQS and Batch access. Do not overwrite pre-existing bucket policies or notification configurations.

## Inventory and Batch continuation

Daily current-version CSV covers the full source without a prefix filter. The delivery policy limits S3 writes to the Inventory prefix from the source ARN and account. Use the existing deployment for continuation. First delivery can take 48 hours.

```bash
.venv/bin/python -m scripts.batch
```

This checks once for the latest [AWS manifest](https://docs.aws.amazon.com/AmazonS3/latest/userguide/storage-inventory-location.html). If absent, wait for the next delivery window. The parser verifies the manifest and compressed file checksums, file sizes, schema, origin, URL-decoded keys, category counts, timestamps, storage class, encryption and each payload's size and ETag. ETag comparison here assumes single-part SSE-S3 uploads. A different generator environment or a snapshot containing a transient probe can fail validation. Investigate before retrying.

Classification uses business context rather than guessing from content. Orders, customers and financial records are restricted because they represent transactional, personal and financial data. Synthetic logs and unpublished product images are internal. Expected counts are 6,500 and 3,500 respectively. These are policy labels, not access controls. CSV inputs are headerless, sorted and URL-encoded. Raw inputs stay under ignored `.local-run/`.

**Current blocker.** The active profile cannot create or inspect the two project IAM roles. An administrator must enable scoped lifecycle access for the tag and copy roles in [processing.tf](infrastructure/processing.tf), including inline policies and passing those roles only to Batch Operations. The operator needs [Batch permissions](https://docs.aws.amazon.com/AmazonS3/latest/userguide/batch-ops-iam-role-policies.html) including CreateJob and DescribeJob. No account-wide settings are required. The last full plan proposed four additions and no changes or deletions.

```bash
.venv/bin/python -c 'from scripts.listing_benchmark import connect; connect()'
terraform -chdir=infrastructure plan -out=next.tfplan
# Review the saved plan before applying.
terraform -chdir=infrastructure apply next.tfplan
.venv/bin/python -m scripts.batch --execute
```

Use a quiet dataset. Batch tagging replaces the complete tag set on these experimental objects. Two tag jobs apply one classification per manifest. Only after independent GetObjectTagging checks on all keys does the copy job target the destination. It preserves keys and metadata. The verifier checks all destination keys, sizes, ETags, tags, MIME types, encryption and exact payloads against the generator.

The runner requests [all-task reports](https://docs.aws.amazon.com/AmazonS3/latest/userguide/batch-ops-examples-reports.html), checks CSV checksums and unique successful task coverage, and stores private job checkpoints. It polls for up to five minutes per invocation. Resume pending jobs with the same command and intact checkpoints. Inspect failed tasks under the Inventory bucket's reports prefix before any remediation. Never clear checkpoints or resubmit the whole dataset to recover a partial failure.

## Events, monitoring and recovery

S3 ObjectCreated notifications go to a source-restricted SQS queue with managed encryption. The local Python consumer uses the existing profile. This avoids Lambda role and CloudWatch Logs provisioning, which the profile denied. Start the consumer during the upload window for new data with `.venv/bin/python -m scripts.processor`. Stop it before running the standalone probe, which consumes its own events.

The worker reads current state, preserves unrelated tags and updates classification only when necessary. Tag changes do not emit ObjectCreated events. Unknown categories and invalid order/customer JSON go to review. The JSON check reads up to 64 KiB. Structured output reports classification and changes. API failures leave messages unacknowledged for redelivery after 60 seconds. Check queue depth, inspect repeated failures and restart the consumer before the four-day retention period expires. The consumer requires a running process and valid credentials. Simultaneous overwrites are outside the experiment.

`.venv/bin/python -m scripts.event_check` creates a temporary order, verifies review, conditionally corrects it, verifies reclassification and conditionally deletes only the probe. [Live evidence](reports/event_validation.json) shows review after 2.725 s and restricted after 1.149 s on correction. The original source digest and byte total matched afterward. This demonstrates application-level recovery. Transport failure redelivery was tested locally.

## Cost, verification and teardown

Source payload volume is about 0.104 decimal GB. Three proposed jobs at [AWS's published job fee](https://aws.amazon.com/s3/pricing/) of $0.25 would cost $0.75 in job fees alone. Include per-object processing, LIST, PUT, GET, tagging, Inventory, report storage, SQS and ongoing storage separately. Actual billing was not verified. The [Cost Explorer endpoint](https://docs.aws.amazon.com/general/latest/gr/billing.html) is outside the Frankfurt-only scope.

1. After real jobs, run `.venv/bin/python -m scripts.verify` and the full test suite. Archive sanitized results, reconcile failures, verify job termination and stop producers and consumers. Preserve raw AWS evidence privately before removal.
2. Only after successful end-to-end validation, recheck STS and the three Terraform outputs. Remove the notification and daily Inventory configuration via a reviewed targeted Terraform destroy plan. Confirm no writes remain and the queue is drained.
3. Review paginated keys for ownership. Stop on unknown data. Empty only the three verified project buckets using `aws s3 rm s3://BUCKET --recursive --profile s3-object-management --region eu-central-1` for each verified name. Check for remaining versions and multipart uploads. Keep force_destroy disabled.
4. Review `terraform -chdir=infrastructure plan -destroy -out=cleanup.tfplan` and apply only the verified project deletion plan. Verify empty Terraform state, bucket absence, queue deletion and role absence. Access denied is inconclusive. Record actual costs using authorized billing access.

## Completion assessment

| Scope | Evidence and status |
|---|---|
| Setup, secure storage, synthetic upload, listing and performance | Completed. Tests and benchmark reports included. |
| Inventory | Configuration verified. Delivery pending. |
| Classification, Batch tagging and copying | Implementation and local tests available. Live validation pending. |
| New uploads and controlled failure | Live probe passed. Full pipeline validation pending. |
| Cleanup and cost reconciliation | Deferred until successful end-to-end execution. |
| Portfolio and assessment | Repository and runbook prepared. Final evidence and independent competency assessment outstanding. |

For the independent assessment, a reviewer should reproduce one listing, explain the extra prefix request, reject a damaged input, trace a task through its completion report and demonstrate safe recovery without replaying successful work. Record the review separately. No independent sign-off is claimed.

## Synthetic data and concurrent uploads

Run from the repository root with the project virtual environment (tested with Python 3.14).

```bash
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m unittest discover -s tests -v
.venv/bin/python -m scripts.upload --dry-run
.venv/bin/python -m scripts.upload --dry-run --total 137 --seed 7 --start 2026-03-01 --end 2026-03-31 --workers 4 --max-in-flight 8
```

Dry run is the default and needs neither Terraform nor AWS access. The default
10,000 objects are 40% orders, 20% customers, 25% logs, 10% product images
and 5% financial reports. Custom totals use largest remainders with ties
resolved in that order. Dates include both endpoints (2026-01-01 through
2026-12-23 by default). Seed 42 and per-object random streams make results
independent of scheduling in the same Python and Pillow environment.
Size checks use bounds that satisfy both decimal and binary KB limits.

Workers generate payloads in memory and discard them after processing.
The defaults are 10 workers, 20 submitted but uncollected tasks at most,
and a 20-connection pool (override with `--pool-size`). Progress goes to
stderr every 100 completions. JSON on stdout includes counts, bytes, elapsed
seconds, peak pending tasks and errors by key. Rates measure generated data
in dry runs and successful writes in upload mode. Any object failure gives
a nonzero exit status.

### Live use only after upload authorization

`.venv/bin/python -m scripts.upload --upload` makes billable S3 PUT requests.
It requires Terraform on PATH, the initialized infrastructure directory
with the deployed source_bucket_name output, and a valid s3-object-management
profile in eu-central-1. Standard retries allow five attempts including the
first request. Repeating keys overwrites existing objects in the unversioned
source bucket. Obtain approval before increasing the 10,000-object experiment.
