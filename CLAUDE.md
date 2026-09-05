# th3seus-tools

Development utilities for TH3SEUS project.

## Overview

Miscellaneous scripts and tools for development and testing.

## Usage

```bash
# Activate virtual environment
source .venv/bin/activate

# Run main script
python main.py
```

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Files

- `main.py` — Main utility script
- `requirements.txt` — Python dependencies

## Gotchas

### Use main.py to empty a bucket, not `aws s3 rb --force`

`main.py` calls `delete_objects` with up to 1000 keys per request, which is the
API behind the console's "Empty bucket" button. `aws s3 rb --force` looks
equivalent and is not: it issues one `DeleteObject` per key. Verified under
`--debug` against a 217 object bucket, which produced exactly 217
`DeleteObject` calls and zero `DeleteObjects`.

Measured against this account: 5.2 objects/s for `rb --force`, against 2,306
objects/s for a batched run, so the 560,422 objects of the SST teardown went
from an estimated 31 hours to 4 minutes. That 2,306 figure came from a variant
that spread the batches over 12 threads; `empty_bucket` here is single
threaded, so expect less. The 1000x reduction in request count is the part that
comes from batching alone. Neither approach costs money, since S3 bills nothing
for DELETE requests, so the difference is entirely wall clock.

Two further traps from that teardown:

- `aws s3 rb` rejects `--only-show-errors`, even though `s3 rm` and `s3 sync`
  accept it. All seven invocations failed and deleted nothing while the loop
  reported success. Check the effect with `head-bucket`, not the exit code.
- For a bucket too large even for the batched path, an `Expiration: Days=1`
  lifecycle rule empties it server side with no client requests at all. It
  costs a 24 to 48 hour sweep, and the bucket cannot be deleted until it
  finishes.

## Approach
- Read existing files before writing. Don't re-read unless changed.
- Thorough in reasoning, concise in output.
- No sycophantic openers or closing fluff.
- No emojis or em-dashes.
- Do not guess APIs, versions, flags, commit SHAs, or package names. Verify by reading code or docs before asserting.
