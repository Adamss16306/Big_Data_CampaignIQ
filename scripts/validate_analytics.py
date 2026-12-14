"""Independent standard-library oracle against the shared REAL sample and Spark output."""
import argparse
import csv
import hashlib
import json
import math
import statistics
from collections import Counter, defaultdict
from pathlib import Path


def read_parts(root, name):
    paths = sorted((root / name).glob("part-*.json"))
    assert paths, f"Missing Spark output: {name}"
    return [json.loads(line) for path in paths for line in path.read_text().splitlines() if line.strip()]


def expected_metrics(events):
    counts = Counter(e["event_type"] for e in events)
    impressions = [e for e in events if e["event_type"] == "impression"]
    return dict(impressions=counts["impression"], clicks=counts["click"], conversions=counts["conversion"],
                unique_impression_users=len({e["uid"] for e in impressions}),
                total_cost=math.fsum(e["cost"] for e in impressions),
                ctr=counts["click"] / counts["impression"] if counts["impression"] else None,
                observed_cvr_proxy=counts["conversion"] / counts["click"] if counts["click"] else None)


def check_metrics(row, expected):
    for key, value in expected.items():
        if isinstance(value, float):
            assert row[key] is not None and math.isclose(row[key], value, rel_tol=1e-10, abs_tol=1e-12), (key, row, value)
        else:
            assert row[key] == value, (key, row, value)


def validate(root, events_path, sample_path):
    events = [json.loads(line) for line in events_path.read_text().splitlines() if line]
    assert len({e["event_id"] for e in events}) == len(events)
    dataset_id = hashlib.sha256(events_path.read_bytes()).hexdigest()
    by_campaign, by_window = defaultdict(list), defaultdict(list)
    for event in events:
        by_campaign[event["campaign"]].append(event)
        by_window[(event["campaign"], event["event_time_seconds"] // 300 * 300)].append(event)
    # Cross-check canonical event counts against the original TSV without invoking Spark.
    with sample_path.open() as source:
        sample = list(csv.DictReader(source, delimiter="\t"))
    assert sum(e["event_type"] == "impression" for e in events) == len(sample)
    assert sum(e["event_type"] == "click" for e in events) == sum(int(r["click"]) for r in sample)
    unique_conversions = {(r["conversion_id"], r["uid"], r["conversion_timestamp"]) for r in sample if r["conversion"] == "1"}
    assert sum(e["event_type"] == "conversion" for e in events) == len(unique_conversions)
    history = read_parts(root, "historical_metrics")
    windows = read_parts(root, "window_metrics")
    assert len(history) == len(by_campaign)
    assert len(windows) == len(by_window)
    assert {r["campaign"] for r in history} == set(by_campaign)
    assert len({r["campaign"] for r in history}) == len(history), "Duplicate historical campaigns"
    assert {(r["campaign"], r["window_start_seconds"]) for r in windows} == set(by_window)
    assert len({(r["campaign"], r["window_start_seconds"]) for r in windows}) == len(windows)
    for row in history:
        assert row["dataset_id"] == dataset_id and row["source"] == "historical"
        records = by_campaign[row["campaign"]]
        check_metrics(row, expected_metrics(records))
        assert row["first_event_seconds"] == min(e["event_time_seconds"] for e in records)
        assert row["last_event_seconds"] == max(e["event_time_seconds"] for e in records)
        assert row["last_impression_seconds"] == max(e["event_time_seconds"] for e in records if e["event_type"] == "impression")
        for metric, rank in [("impressions", "impression_rank"), ("ctr", "ctr_rank"), ("observed_cvr_proxy", "cvr_rank")]:
            value = row[metric]
            expected_rank = None if value is None else 1 + len({r[metric] for r in history if r[metric] is not None and r[metric] > value})
            assert row[rank] == expected_rank
    for row in windows:
        assert row["dataset_id"] == dataset_id
        assert row["source"] == "batch_reference" and row["window_end_seconds"] == row["window_start_seconds"] + 300
        check_metrics(row, expected_metrics(by_window[(row["campaign"], row["window_start_seconds"])]))
    comparison = read_parts(root, "benchmark_counts")
    assert len(comparison) == len(by_campaign)
    assert {r["campaign"] for r in comparison} == set(by_campaign)
    assert len({r["campaign"] for r in comparison}) == len(comparison)
    run_ids = {r["run_id"] for r in comparison}
    assert len(run_ids) == 1 and all(r["dataset_id"] == dataset_id for r in comparison)
    assert len({r["rsd"] for r in comparison}) == 1
    for row in comparison:
        exact = expected_metrics(by_campaign[row["campaign"]])["unique_impression_users"]
        assert row["exact_users"] == exact
        assert isinstance(row["approx_users"], int) and row["approx_users"] >= 0
        assert math.isclose(row["relative_error"], abs(row["approx_users"] - exact) / exact)
    trials = read_parts(root, "benchmark_trials")
    assert Counter(r["algorithm"] for r in trials)["exact"] == Counter(r["algorithm"] for r in trials)["hll"] >= 2
    assert all(r["dataset_id"] == dataset_id and r["input_rows"] == len(sample) and r["elapsed_ms"] > 0 for r in trials)
    assert {r["run_id"] for r in trials} == run_ids
    assert {r["rsd"] for r in trials} == {r["rsd"] for r in comparison}
    assert len({(r["algorithm"], r["trial"]) for r in trials}) == len(trials)
    assert {r["trial"] for r in trials if r["algorithm"] == "exact"} == {r["trial"] for r in trials if r["algorithm"] == "hll"}
    for row in trials:
        for field in ("elapsed_ms", "process_cpu_ms", "heap_used_after_bytes", "gc_time_ms"):
            assert math.isfinite(row[field]) and row[field] >= 0
    summary = dict(dataset_id=dataset_id, events=len(events), sample_rows=len(sample), campaigns=len(history),
                   windows=len(windows), **dict(Counter(e["event_type"] for e in events)),
                   mean_relative_error=statistics.mean(r["relative_error"] for r in comparison),
                   max_relative_error=max(r["relative_error"] for r in comparison),
                   median_ms={a: statistics.median(r["elapsed_ms"] for r in trials if r["algorithm"] == a) for a in ("exact", "hll")},
                   checks="PASS: TSV counts, every campaign/window metric, rankings, null rates, exact/HLL comparison and trial provenance")
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, default=Path("analytics-output"))
    parser.add_argument("--events", type=Path, default=Path("dataset/campaign_events_demo.jsonl"))
    parser.add_argument("--sample", type=Path, default=Path("dataset/criteo_demo.tsv"))
    options = parser.parse_args()
    print(json.dumps(validate(options.output, options.events, options.sample), indent=2))
