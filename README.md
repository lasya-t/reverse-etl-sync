# reverse-etl-sync

Pushing warehouse data (customer churn scores and lifetime value) into a CRM, the "reverse ETL" job that
sales and support tools depend on. The CRM is a small FastAPI mock with the habits real ones have:

- at most 100 records per batch request
- a token-bucket rate limit (40 requests/s, burst 8) that answers `429` with `Retry-After`
- per-record validation errors inside an otherwise successful response
- an append-only events endpoint, where sending a batch twice records it twice
- optionally, a `502` *after* the write has already happened, so the client can't tell whether it worked
- cursor pagination for reading everything back

The warehouse side is DuckDB, which also holds the sync state: a hash of each row as last sent, a dead-letter
table for rows the CRM refused, and the event batches already delivered.

## How the sync works

1. Map warehouse columns to CRM fields and hash the result.
2. Send only rows whose hash differs from the last successful send, plus archive markers for customers
   who left the warehouse.
3. Batch by 100. On `429` wait for `Retry-After`; on `5xx` back off exponentially with jitter.
4. Write the sync state after each batch, so a crash loses at most one batch.
5. Rows the CRM refuses go to the dead-letter table and aren't resent until they change.
6. Events carry an `Idempotency-Key` derived from the batch's event IDs, so a retry or a rerun of the job
   can't record them twice.
7. Reconcile: page through the whole CRM and compare with the warehouse.

## Results

`python -m retl` (with `PYTHONPATH=src`). 5,000 customers, 25 with an invalid email.

**Day 2: full resync vs changes only** (150 scores changed, 49 customers new, 25 left):

| day-2 sync | records sent | requests | rejected again | missing in CRM | archived but still live | field mismatches |
|---|---|---|---|---|---|---|
| full | 5,049 | 100 | 25 | 0 | 0 | 0 |
| changes only | 224 | 3 | 0 | 0 | 0 | 0 |

Same end state for 4.4% of the records and 3% of the requests. The full resync also used half its requests
on `429` retries.

**Lost responses on the events endpoint** (10% of batches applied, then answered `502`):

| idempotency key | events in warehouse | events in CRM | duplicates |
|---|---|---|---|
| no | 3,000 | 3,400 | **400** |
| yes | 3,000 | 3,000 | 0 |

Four batches were retried, and without a key each one was recorded twice. Upserting contacts by
`external_id` is already safe to repeat; appending isn't, and that's where a key matters.

**Rate limit**

| honours Retry-After | outcome | requests | 429s | contacts synced |
|---|---|---|---|---|
| yes | completed | 89 | 39 | 4,975 |
| no (retry at once) | gave up after 6 attempts | 22 | 8 | 1,295 |

Retrying immediately just burns the attempts while the bucket is still empty.

**Crash after 20 batches, then rerun:** 2,000 records sent before the crash, 3,000 on the rerun, 5,000 in
total. Nothing was sent twice and reconciliation came back clean.

### Two bugs that reconciliation found

- **Customers who left were never archived.** The archive marker carries no email, and the CRM validated
  every record's email, so it refused all 25 markers. The sync saw "rejected" and carried on;
  reconciliation showed 25 contacts that should have been archived still live. The fix: the CRM only checks
  the email when the record has one (new contacts still must).
- **Bad rows were resent every day.** The 25 invalid emails failed again on every run. They now go to the
  dead-letter table with their hash and are skipped until the row changes.

Both would have gone unnoticed by looking only at whether the job succeeded.

## Layout

```
src/retl/crm.py           mock CRM (FastAPI)
src/retl/warehouse.py     customers, day-to-day changes, events
src/retl/sync.py          planning, batching, retries, state, idempotency, reconciliation
src/retl/experiments.py   the comparisons above
tests/                    pytest
```

## Run

```
pip install -r requirements.txt
PYTHONPATH=src python -m retl
pytest -q
```

The tests and experiments call the CRM in-process through FastAPI's `TestClient`, which is an `httpx.Client`,
so the sync code is the same code that would talk to a real HTTP endpoint.

## Limits

A mock CRM, not a real one: no auth, no field-level permissions, no API quotas per day, and the rate limit
is per process. Deletes are soft (archive), which is what most CRMs want.
