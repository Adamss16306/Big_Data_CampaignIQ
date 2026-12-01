# CampaignIQ — Criteo Dataset Exploration (A01)

**Date:** December 1, 2026  
**Status:** Exploration completed; cleaning and sampling pending.

## 1. Objective and setup

Explore the real Criteo Attribution Dataset before cleaning, sampling and event generation. The Scala implementation uses `CriteoSchema.scala` and `DatasetExplorer.scala`, Spark SQL/DataFrames 4.0.1, Scala 2.13.16 and Java 21. The successful full run used a 2 GiB JVM heap, `local[2]`, 400 shuffle partitions and 32 MiB file partitions. It completed in 360 seconds. The subsequent configurable Spark settings change compiled successfully but was not rerun end-to-end.

Dataset: [Criteo Attribution Dataset](https://huggingface.co/datasets/criteo/criteo-attribution-dataset). Input is a headered, tab-separated file with an explicit schema.

## 2. Dataset structure

| Fields | Spark type |
|---|---|
| timestamp, conversion_timestamp, time_since_last_click | Long |
| uid, campaign, conversion_id, cat1–cat9 | String |
| conversion, attribution, click, click_pos, click_nb | Integer |
| cost, cpo | Double |

All fields are nullable in the input schema. Identifiers are treated as strings rather than numerical measurements.

## 3. Dimensions and missing values

| Metric | Result |
|---|---:|
| Total rows | 16,469,104 |
| Columns | 22 |
| Fully null rows | 77 |
| Partially null rows | 0 |
| Non-empty rows | 16,469,027 |
| Empty strings in parsed string columns | 0 |
| Distinct non-empty rows | 16,468,027 |
| Excess exact duplicate rows | 1,000 |
| Duplicate rate among non-empty rows | 0.006072% |

Each column contains 77 nulls, all in the same fully null rows. The underlying cause of these rows has not been established. Exact duplicates are measured across all 22 parsed columns; identical records are not automatically proven to be duplicate real-world events.

## 4. Sentinel values and click history

| Field | Count of -1 |
|---|---:|
| conversion_timestamp | 15,662,787 |
| conversion_id | 15,662,787 |
| click_pos | 15,662,787 |
| click_nb | 15,662,787 |
| time_since_last_click | 8,771,350 |
| All other fields | 0 |

All 15,662,787 records with conversion=0 have -1 in the four conversion-related fields above; none of the 806,240 conversion=1 records do. These sentinels should not be treated as ordinary numerical measurements or blindly removed.

| Click flag | Records | Last-click sentinel | Available last-click value |
|---|---:|---:|---:|
| 0 | 10,521,113 | 6,130,300 | 4,390,813 |
| 1 | 5,947,914 | 2,641,050 | 3,306,864 |

The current click flag and available click history are distinct concepts.

## 5. Conversion identity

| Metric | Result |
|---|---:|
| Conversion-positive records | 806,240 |
| Distinct conversion IDs | 435,810 |
| Repeated conversion IDs | 140,835 |
| Excess records when grouped by ID | 370,430 |
| Maximum records per ID | 164 |
| IDs with multiple users | 2,910 |
| IDs with multiple campaigns | 2,859 |
| IDs with multiple conversion timestamps | 2,910 |
| Distinct (conversion_id, uid, conversion_timestamp) keys | 438,730 |
| Repeated composite keys | 139,779 |
| Excess records when grouped by composite key | 367,510 |
| Composite keys with multiple campaigns | 0 |

The composite key is a candidate for conversion-event identity because each observed key maps to one campaign. This does not prove real-world uniqueness. Repeated conversion references must not be removed from impression records merely because they share a conversion ID. Attribution semantics and event identity must be agreed before event generation.

## 6. Temporal analysis

The following day conversions assume timestamp units are seconds; the observed 30-day delay bound supports this interpretation.

| Metric | Result |
|---|---:|
| Minimum impression timestamp | 0 |
| Maximum impression timestamp | 2,671,199 |
| Impression span | 30.92 days |
| Minimum valid conversion timestamp | 41 |
| Maximum valid conversion timestamp | 5,262,888 |
| Minimum conversion delay | 1 second |
| Maximum conversion delay | 2,591,997 seconds |
| Mean conversion delay | 616,720.66 seconds (7.14 days) |
| Negative impression timestamps | 0 |
| Conversion timestamps below -1 | 0 |
| Negative conversion delays | 0 |
| Conversion delays over 30 days | 0 |

Conversion delays are calculated per conversion-positive record, not per distinct conversion. Conversion events should use their recorded conversion time; replay must account for conversions beyond the impression observation period.

## 7. Descriptive statistics

### Raw values (including sentinels)

| Field | Count | Mean | Std. dev. | Min | Q1 | Median | Q3 | Max |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| cost | 16,469,027 | 0.000293254 | 0.000868960 | 0.00001 | 0.0000224215 | 0.0000760881 | 0.000235294 | 0.0583448 |
| cpo | 16,469,027 | 0.196428 | 0.118639 | 0.004 | 0.106525 | 0.191897 | 0.273242 | 1.01631 |
| click_pos | 16,469,027 | -0.831268 | 1.532195 | -1 | -1 | -1 | -1 | 173 |
| click_nb | 16,469,027 | -0.662608 | 2.696196 | -1 | -1 | -1 | -1 | 174 |
| time_since_last_click | 16,469,027 | 271359.46 | 527311.34 | -1 | -1 | -1 | 273556 | 2592000 |

### Valid nonnegative values only

| Field | Count | Mean | Std. dev. | Min | Q1 | Median | Q3 | Max |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| click_pos | 806,240 | 2.446678 | 6.054486 | 0 | 0 | 1 | 2 | 173 |
| click_nb | 806,240 | 5.891891 | 10.164667 | 1 | 1 | 3 | 6 | 174 |
| time_since_last_click | 7,697,677 | 580569.32 | 644499.74 | 1 | 83062 | 338338 | 872317 | 2592000 |

Spark summary percentiles are approximate; displayed statistics are rounded. Cost fields are treated as relative values, not verified currency amounts.

## 8. Logical validation

All eight tested violation counts were zero: nonbinary conversion, click and attribution flags; negative cost and cpo; attribution without conversion; invalid click position among conversion-positive records (position < 0, count <= 0 or position >= count); and click history below -1. These checks do not establish universal data validity and do not count nulls as violations; nulls are reported separately.

## 9. Recommendations for A02–A04

- Exclude the 77 fully null parsed records during cleaning and document the before/after counts.
- Review the 1,000 excess exact duplicates before deciding whether to remove them. If all are removed together with the fully null rows, the expected count is 16,468,027.
- Preserve meaningful -1 sentinels in the cleaned source or document any explicit mapping to null.
- Preserve impression records with repeated conversion references; evaluate the candidate composite conversion key for conversion-event generation.
- Prepare a reproducible real-data sample that retains temporal and conversion relationships; document the sampling method and actual size.
- Keep the full dataset outside Git and provide acquisition/setup instructions.

## 10. Verification and limitations

The full refactored analysis completed successfully and reproduced the previously measured dimensions, missing values, duplicates, conversion counts and timestamp statistics. The added composite-key and valid-value analyses also completed. No cleaning or sampling was performed in A01. Cross-device execution, the cause of fully null rows and definitive conversion-event identity remain unverified. Runtime improvement was not benchmarked under equivalent workloads.
