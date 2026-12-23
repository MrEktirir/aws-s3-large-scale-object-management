# aws-s3-large-scale-object-management
Large-scale AWS S3 object management platform using S3 Inventory, Batch Operations, event-driven processing, Terraform, and Python.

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
