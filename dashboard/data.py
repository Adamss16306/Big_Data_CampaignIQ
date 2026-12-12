"""Read-only access to actual C01–C08 results, plus scope-safe dashboard calculations."""
from dataclasses import dataclass
from datetime import datetime, timezone
import json
from pathlib import Path

import numpy as np
import pandas as pd
from pymongo import MongoClient

COLLECTIONS = ("historical_metrics", "window_metrics", "streaming_metrics", "alerts", "benchmark_counts", "benchmark_trials")
COUNTS = ("impressions", "clicks", "conversions")
REQUIRED = {
    "historical_metrics": ("dataset_id", "source", "campaign", *COUNTS, "total_cost", "unique_impression_users"),
    "window_metrics": ("dataset_id", "source", "campaign", *COUNTS, "total_cost", "window_start_seconds", "window_end_seconds", "unique_impression_users"),
    "streaming_metrics": ("dataset_id", "source", "campaign", *COUNTS, "total_cost", "window_start_seconds", "window_end_seconds", "unique_impression_users", "unique_users_method", "batch_id"),
    "alerts": ("dataset_id", "source", "campaign", "rule", "status", "active", "observed_through_seconds", "minimum_count", "threshold", "explanation"),
    "benchmark_counts": ("dataset_id", "run_id", "campaign", "exact_users", "approx_users", "relative_error", "rsd"),
    "benchmark_trials": ("dataset_id", "run_id", "algorithm", "trial", "elapsed_ms", "process_cpu_ms", "heap_used_after_bytes", "input_rows", "rsd"),
}
KEYS = {
    "historical_metrics": ("dataset_id", "source", "campaign"),
    "window_metrics": ("dataset_id", "source", "campaign", "window_start_seconds", "window_end_seconds"),
    "streaming_metrics": ("dataset_id", "source", "campaign", "window_start_seconds", "window_end_seconds"),
    "alerts": ("dataset_id", "source", "campaign", "rule"),
    "benchmark_counts": ("dataset_id", "run_id", "campaign"),
    "benchmark_trials": ("dataset_id", "run_id", "algorithm", "trial"),
}


class DataError(ValueError):
    """A safe, user-facing error; never include MongoDB URIs/credentials."""


def validate_frame(name, rows):
    frame = pd.DataFrame(rows)
    if frame.empty:
        return frame
    missing = set(REQUIRED[name]) - set(frame.columns)
    if missing:
        raise DataError(f"{name}: required columns are missing: {', '.join(sorted(missing))}.")
    for key in KEYS[name]:
        if frame[key].isna().any():
            raise DataError(f"{name}: a logical identity field is missing.")
    for field in ("dataset_id", "source", "campaign", "run_id"):
        if field in frame and not frame[field].map(lambda v: isinstance(v, str) and bool(v.strip())).all():
            raise DataError(f"{name}: {field} must contain nonempty strings.")
    if frame.duplicated(list(KEYS[name])).any():
        raise DataError(f"{name}: duplicate logical records; regenerate or finish writing this snapshot.")
    numeric = [c for c in frame.columns if c in (*COUNTS, "total_cost", "unique_impression_users", "window_start_seconds", "window_end_seconds", "batch_id", "exact_users", "approx_users", "relative_error", "rsd", "trial", "elapsed_ms", "process_cpu_ms", "heap_used_after_bytes", "input_rows", "observed_through_seconds", "minimum_count", "threshold")]
    for field in numeric:
        try:
            frame[field] = pd.to_numeric(frame[field], errors="raise")
        except (TypeError, ValueError):
            raise DataError(f"{name}: {field} must be numeric.") from None
        if not np.isfinite(frame[field]).all() or (frame[field] < 0).any():
            raise DataError(f"{name}: {field} contains missing, negative or nonfinite values.")
    for field in (*COUNTS, "unique_impression_users", "window_start_seconds", "window_end_seconds", "batch_id", "exact_users", "approx_users", "trial", "input_rows"):
        if field in frame and (frame[field] % 1 != 0).any():
            raise DataError(f"{name}: {field} must contain integral values.")
    if "window_start_seconds" in frame:
        if ((frame.window_end_seconds - frame.window_start_seconds != 300) | (frame.window_start_seconds % 300 != 0)).any():
            raise DataError(f"{name}: expected aligned five-minute windows.")
    expected_source = {"historical_metrics": "historical", "window_metrics": "batch_reference", "streaming_metrics": "streaming"}.get(name)
    if expected_source and not frame.source.eq(expected_source).all():
        raise DataError(f"{name}: unexpected source label.")
    if name == "alerts":
        if not frame.status.isin(["active", "clear", "pending", "insufficient_data"]).all():
            raise DataError("alerts: unsupported state; regenerate with C08.")
        if not frame.active.map(lambda v: isinstance(v, (bool, np.bool_))).all() or not frame.active.eq(frame.status.eq("active")).all():
            raise DataError("alerts: active flags disagree with C08 states.")
    return frame


@dataclass(frozen=True)
class Repository:
    source: str = "Spark exports"
    root: str = "analytics-output"
    uri: str = "mongodb://localhost:27018"
    database: str = "campaigniq"
    max_rows: int = 100000

    def read(self, name, dataset=None, source=None):
        if name not in COLLECTIONS:
            raise DataError("Unknown analytics collection.")
        if self.source == "MongoDB":
            query = {}
            if dataset is not None:
                query["dataset_id"] = dataset
            if source is not None:
                query["source"] = source
            try:
                with MongoClient(self.uri, serverSelectionTimeoutMS=3000, connectTimeoutMS=3000, socketTimeoutMS=10000) as client:
                    rows = list(client[self.database][name].find(query, {"_id": 0}).limit(self.max_rows + 1))
            except Exception:
                raise DataError("MongoDB could not be read. Check the server, MONGO_URI and MONGO_DATABASE.") from None
        else:
            folder = Path(self.root) / name
            if not folder.exists():
                return pd.DataFrame()
            if not (folder / "_SUCCESS").exists():
                raise DataError(f"{name}: export is incomplete or still being written; wait for Spark to finish.")
            rows = []
            try:
                for path in sorted(folder.glob("part-*.json")):
                    with path.open(encoding="utf-8") as stream:
                        for line in stream:
                            if not line.strip():
                                continue
                            record = json.loads(line)
                            if not isinstance(record, dict):
                                raise ValueError("Expected object")
                            if (dataset is None or record.get("dataset_id") == dataset) and (source is None or record.get("source") == source):
                                rows.append(record)
                            if len(rows) > self.max_rows:
                                break
                    if len(rows) > self.max_rows:
                        break
            except (OSError, ValueError):
                raise DataError(f"{name}: cannot read valid JSON part files.") from None
        if len(rows) > self.max_rows:
            raise DataError(f"{name}: more than {self.max_rows:,} records match. Narrow or archive the dataset; results were not truncated.")
        return validate_frame(name, rows)

    def datasets(self, name, source=None):
        if self.source != "MongoDB":
            frame = self.read(name, source=source)
            return sorted(frame.dataset_id.unique()) if not frame.empty else []
        try:
            with MongoClient(self.uri, serverSelectionTimeoutMS=3000, connectTimeoutMS=3000, socketTimeoutMS=10000) as client:
                values = client[self.database][name].distinct("dataset_id", {"source": source} if source else {})
                if not all(isinstance(v, str) and v.strip() for v in values):
                    raise DataError(f"{name}: invalid dataset namespace.")
                return sorted(values)
        except DataError:
            raise
        except Exception:
            raise DataError("MongoDB could not be read. Check the server, MONGO_URI and MONGO_DATABASE.") from None


def with_rates(frame):
    result = frame.copy()
    if result.empty:
        return result
    result["ctr"] = result.clicks / result.impressions.replace(0, np.nan)
    result["observed_cvr_proxy"] = result.conversions / result.clicks.replace(0, np.nan)
    return result


def aggregate_windows(windows):
    """Only additive metrics can be combined across windows; exact/HLL audiences cannot."""
    if windows.empty:
        return pd.DataFrame()
    grouped = windows.groupby("campaign", as_index=False)[[*COUNTS, "total_cost"]].sum()
    return with_rates(grouped)


def select_windows(windows, campaigns, bounds):
    result = windows
    if campaigns:
        result = result[result.campaign.isin(campaigns)]
    if bounds is not None and not result.empty:
        start, end = bounds
        # Only complete windows in [start,end) are selected. Boundaries are aligned to 300 seconds.
        result = result[(result.window_start_seconds >= start) & (result.window_end_seconds <= end)]
    return result.copy()


def totals(frame):
    counts = {field: int(frame[field].sum()) if not frame.empty else 0 for field in COUNTS}
    return {**counts, "ctr": counts["clicks"] / counts["impressions"] if counts["impressions"] else None,
            "observed_cvr_proxy": counts["conversions"] / counts["clicks"] if counts["clicks"] else None}


def trend(windows, grain):
    if windows.empty:
        return pd.DataFrame()
    data = windows.copy()
    data["period_seconds"] = (data.window_start_seconds // grain * grain).astype("int64")
    values = data.groupby("period_seconds", as_index=False)[[*COUNTS, "total_cost"]].sum()
    # Sparse periods stay missing. Do not invent observed zeros between sampled events.
    return with_rates(values)


def csv_bytes(frame):
    safe = frame.copy()
    for field in safe.select_dtypes(include="object"):
        safe[field] = safe[field].map(lambda v: "'" + v if isinstance(v, str) and v.lstrip().startswith(("=", "+", "-", "@")) else v)
    return safe.to_csv(index=False).encode("utf-8-sig")


def read_time():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
