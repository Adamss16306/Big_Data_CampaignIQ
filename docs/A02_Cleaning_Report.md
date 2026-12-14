# A02 — Clean and Validate Dataset

## 1. Objective

Implement a reproducible data cleaning and validation process for the Criteo Attribution Dataset using Apache Spark and Scala.

## 2. Implementation

- Source file: `src/main/scala/DatasetCleaner.scala`
- Schema: `src/main/scala/CriteoSchema.scala`
- Processing framework: Apache Spark DataFrames
- Input format: TSV

## 3. Cleaning Rules

- Remove records containing null values.
- Validate binary fields: conversion, click, and attribution.
- Reject negative, NaN, and infinite cost values.
- Validate impression and conversion timestamps.
- Validate conversion-related sentinel values.
- Validate click positions and click history.
- Preserve meaningful `-1` sentinel values.

## 4. Design Decisions

- Exact duplicate records are preserved because identical records may represent legitimate impressions.
- Repeated conversion IDs are preserved because multiple impressions may relate to the same conversion.
- The original dataset remains unchanged.
- The cleaning function is reusable by downstream components.
- Spark settings and dataset paths are configurable across different machines.
- No additional full-sized dataset is stored.
- The 30-day conversion delay limit is a validation assumption consistent with the A01 exploration.

## 5. Cleaning Results

| Metric | Before Cleaning | After Cleaning |
|---|---:|---:|
| Total records | 16,469,104 | 16,469,027 |
| Fully null records | 77 | 0 |
| Partially null records | 0 | 0 |
| Invalid binary values | 0 | 0 |
| Invalid costs | 0 | 0 |
| Invalid timestamps | 0 | 0 |
| Invalid conversions | 0 | 0 |
| Invalid click positions | 0 | 0 |
| Invalid click history | 0 | 0 |
| Invalid records | 77 | 0 |

- Removed records: 77
- Data retention rate: 99.999532%
- Execution time: 201 seconds
- Execution date: December 1, 2026
- Post-cleaning validation: Passed

## 6. Execution

Configure the dataset path and JVM memory as described in the main README, then run:

```bash
sbt "runMain DatasetCleaner"
```

## 7. Reusability

Other components can reuse the cleaning logic directly:

```scala
val cleanDf = DatasetCleaner.cleanDataset(rawDf)
```

This ensures consistent cleaning rules across the project.

## 8. Limitations

- Validation confirms compliance with the implemented rules, not the absence of every possible data quality issue.
- Exact duplicate records are intentionally retained.
- Execution time depends on hardware and Spark configuration.
- Cross-machine execution has not yet been tested.

## 9. Next Step

Prepare a shared sample of exactly 10,000 clean real records for parallel development by all team members (A03).

## 10. Conclusion

The cleaning process successfully removed 77 invalid records while preserving 16,469,027 records. All remaining records passed the implemented validation rules.