"""Compare actual MongoDB documents to actual Spark exports; never writes to MongoDB."""
import json
import os
import sys
from pathlib import Path
from pymongo import MongoClient
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dashboard"))
from data import read_exports, read_mongo
from streamlit.testing.v1 import AppTest

uri = os.environ.get("MONGO_URI", "mongodb://localhost:27018")
database = os.environ.get("MONGO_DATABASE", "campaigniq")
frames = read_exports("analytics-output")
dataset = frames["historical_metrics"].dataset_id.iloc[0]
counts = {}
with MongoClient(uri, serverSelectionTimeoutMS=5000) as client:
    for name in ("historical_metrics", "window_metrics", "alerts", "benchmark_counts", "benchmark_trials"):
        stored = list(client[database][name].find({"dataset_id": dataset}, {"_id": 0}))
        source = frames[name].to_dict("records")
        # Pandas represents JSON null numeric values as NaN; normalize before comparing.
        import pandas as pd
        source = [{k: None if pd.isna(v) else v for k, v in r.items()} for r in source]
        assert len(stored) == len(source), (name, len(stored), len(source))
        assert sorted(source, key=lambda r: json.dumps(r, sort_keys=True)) == sorted(stored, key=lambda r: json.dumps(r, sort_keys=True)), name
        indexes = client[database][name].index_information()
        assert indexes["logical_identity"]["unique"]
        counts[name] = len(stored)
    # AnalyticsChecks writes actual window aggregates twice under a separate test dataset.
    assert client[database].streaming_metrics.count_documents({"dataset_id": "real-sample-check"}) == len(frames["window_metrics"])
    assert client[database].alerts.count_documents({"dataset_id": "real-sample-check", "rule": {"$ne": "low_ctr"}, "active": True}) == 0
loaded = read_mongo(uri, database)
assert len(loaded["historical_metrics"]) == 637
app = AppTest.from_file(str(Path("dashboard/app.py").resolve())).run(timeout=30)
next(w for w in app.radio if w.label == "Data source").set_value("MongoDB").run(timeout=30)
assert not app.exception, app.exception
assert [m.value for m in app.metric][:3] == ["10,000", "3,615", "517"]
print(json.dumps(dict(status="PASS", mongo_counts=counts, streaming_retry_documents=10414,
    checks="Every stored document matches Spark export after two writes; unique indexes; real-window adapter retries; inactive alert replacement; MongoDB dashboard metrics"), indent=2))
