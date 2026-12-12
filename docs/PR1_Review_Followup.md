# PR #1 — incomplete Spark export import guard

Addresses Adam's requested change on `MongoStorage.importBatch` at baseline
`8009647` (review comment `4898578665`).

The importer now checks all four batch export directories for a regular
`_SUCCESS` marker and at least one regular `part-*.json` file before creating
MongoDB collections/indexes or importing any documents. `StoreAnalytics` delegates
initialization to the importer so the command cannot initialize the database
before that preflight succeeds.

The preflight is a completion check, not a transaction or a guarantee against
files being changed concurrently. Keep the completed export directories stable
throughout an import. Document parsing, duplicate identity and database failures
can still occur during import; whole-import atomicity is not provided.

## Validation — December 12, 2026

- `sbt -batch compile 'Test / compile'` passed.
- `MongoBatchChecks` passed against an isolated local MongoDB instance using
  the existing real-data exports: 637 historical documents, 10,414 windows,
  637 benchmark counts and 6 trials, verified after two imports.
- The regression check removes `_SUCCESS` from each of the four export
  directories in turn, leaving a valid real-data JSON part in place. All
  attempts are rejected and full document snapshots of all six target
  collections remain unchanged. Test records use a fresh dataset namespace
  so premature writes could not be hidden by replacing identical baseline rows.

Reproduce with completed exports from the C10 generation commands:

```sh
TEST_MONGO=true MONGO_URI=mongodb://127.0.0.1:27038 \
MONGO_DATABASE=campaigniq_pr1_review_test \
sbt -batch 'Test / runMain MongoBatchChecks'
```

Use a fresh dedicated test database. The command does not start MongoDB or
regenerate the analytics exports. The prior nine-stage C10 evidence remains
a record of its earlier baseline; this follow-up records the targeted checks
for this fix and does not claim a new full-suite or live Kafka run.

## Other review recommendations

GitHub Actions, server-side dashboard filtering for large namespaces, and
the shared live Kafka/watermark/checkpoint/observation-cutoff integration test
remain follow-up work. They are not implemented by this import-guard change.
Neither this change nor validation merges `Tasbeeh`, `Shahd`, `develop` or `main`.
