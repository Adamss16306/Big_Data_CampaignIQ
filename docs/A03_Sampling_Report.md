# A03 — Prepare Shared Real Data Sample

## 1. Objective

Prepare a shared sample of exactly 10,000 clean real records from the Criteo Attribution Dataset to enable parallel development by all CampaignIQ team members.

## 2. Implementation

- Source file: `src/main/scala/DatasetSampler.scala`
- Schema: `src/main/scala/CriteoSchema.scala`
- Cleaning module: `src/main/scala/DatasetCleaner.scala`
- Processing framework: Apache Spark DataFrames
- Output file: `dataset/criteo_sample.tsv`

## 3. Sampling Method

The sampling process performs the following steps:

1. Load the original Criteo Attribution Dataset.
2. Apply the reusable A02 cleaning rules.
3. Calculate a deterministic `xxhash64` value using all dataset columns.
4. Order records by their hash values and original columns.
5. Select exactly 10,000 records.
6. Cache and validate the selected sample.
7. Calculate sample statistics.
8. Sort the sample by timestamp and remaining columns.
9. Export the sample as a single TSV file with a header.
10. Reload the exported file and verify its record count.

## 4. Design Decisions

- Deterministic hash-based sampling supports reproducibility.
- All records originate from the real Criteo dataset.
- All 22 original columns are preserved.
- A02 cleaning rules are reused rather than duplicated.
- Meaningful sentinel values and exact duplicate records are preserved.
- Only the small sample is cached to reduce memory pressure.
- The exported file is sorted chronologically by impression timestamp.
- The original dataset remains unchanged.
- The shared sample allows team members to develop their components independently.

## 5. Sample Results

| Metric | Result |
|---|---:|
| Requested records | 10,000 |
| Selected records | 10,000 |
| Saved records | 10,000 |
| Columns | 22 |
| Unique users | 9,981 |
| Unique campaigns | 637 |
| Clicked records | 3,615 |
| Conversion records | 518 |
| Attributed records | 285 |
| Minimum timestamp | 237 |
| Maximum timestamp | 2,671,189 |
| Invalid records | 0 |
| File size | 1,575,698 bytes |
| Execution time | 77 seconds |

Execution date: December 2, 2026.

## 6. Data Quality Validation

| Validation Check | Invalid Records |
|---|---:|
| Fully null records | 0 |
| Partially null records | 0 |
| Invalid binary values | 0 |
| Invalid costs | 0 |
| Invalid timestamps | 0 |
| Invalid conversions | 0 |
| Invalid click positions | 0 |
| Invalid click history | 0 |

All selected records passed the implemented A02 validation rules.

The exported TSV was successfully reloaded and its record count was verified.

## 7. Comparison with the Full Clean Dataset

| Metric | Full Clean Dataset | Sample |
|---|---:|---:|
| Records | 16,469,027 | 10,000 |
| Columns | 22 | 22 |
| Clicked records (%) | 36.12% | 36.15% |
| Conversion records (%) | 4.90% | 5.18% |

The sample preserves similar click and conversion record proportions to the full clean dataset. However, these measurements do not establish statistical representativeness across all dataset characteristics.

## 8. Execution

Configure the environment as described in [Dataset Setup](Dataset_Setup.md), then run:

```bash
sbt "runMain DatasetSampler"
```

Output:

```text
dataset/criteo_sample.tsv
```

Running the sampler again replaces the existing sample file.

## 9. Limitations

- Hash-based sampling does not guarantee complete user journeys or conversion histories.
- Exact duplicate records receive identical hash values.
- Conversion record counts do not necessarily represent unique conversion events.
- Sampling across the full timestamp range may produce sparse streaming windows.
- Reproducibility across repeated executions and different machines has not yet been independently tested.
- The exported file was checked for record count, but full round-trip content equality was not tested.
- This sample is intended for development rather than final performance benchmarking.

## 10. Next Steps

- Distribute the shared sample to all team members.
- Transform the sampled records into JSON events.
- Use the shared data for batch processing, streaming development, and database integration.
- Prepare a larger real-data event sample for the final demonstration.

## 11. Conclusion

The sampling process successfully generated a shared TSV file containing exactly 10,000 real records and all 22 original columns. All selected records passed the implemented validation rules. The sample is suitable for initial parallel development.