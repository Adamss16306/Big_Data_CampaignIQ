"""Read only real Spark exports or MongoDB collections. No fallback/generated records."""
import json
from pathlib import Path
import pandas as pd

COLLECTIONS = ("historical_metrics", "window_metrics", "streaming_metrics", "alerts", "benchmark_counts", "benchmark_trials")


def read_exports(root):
    result = {}
    for name in COLLECTIONS:
        rows = []
        for part in sorted((Path(root) / name).glob("part-*.json")):
            with part.open() as source:
                rows.extend(json.loads(line) for line in source if line.strip())
        result[name] = pd.DataFrame(rows)
    return result


def read_mongo(uri, database):
    from pymongo import MongoClient
    with MongoClient(uri, serverSelectionTimeoutMS=5000) as client:
        client.admin.command("ping")
        # Limit collections deliberately; do not claim totals for truncated collections.
        result = {}
        for name in COLLECTIONS:
            collection = client[database][name]
            if collection.count_documents({}) > 100000:
                raise ValueError(f"{name} exceeds the dashboard's 100,000-document limit; narrow the database/export first.")
            result[name] = pd.DataFrame(list(collection.find({}, {"_id": 0})))
        return result


def filter_dataset(tables, dataset_id):
    return {name: frame[frame.dataset_id == dataset_id].copy()
            if not frame.empty and "dataset_id" in frame else frame.copy()
            for name, frame in tables.items()}
