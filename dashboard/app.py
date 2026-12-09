import os
from pathlib import Path
import pandas as pd
import streamlit as st
from data import read_exports, read_mongo, filter_dataset

st.set_page_config(page_title="CampaignIQ", page_icon="📊", layout="wide")
st.title("CampaignIQ")
st.caption("Real Criteo sample • rates are event-count proxies • dataset times are relative seconds mapped to UTC in 1970")
source = st.sidebar.radio("Data source", ["Spark exports", "MongoDB"])
st.sidebar.button("Refresh data")  # Script reruns; reads below are intentionally not cached.
try:
    if source == "MongoDB":
        tables = read_mongo(os.environ.get("MONGO_URI", "mongodb://localhost:27018"),
                            os.environ.get("MONGO_DATABASE", "campaigniq"))
    else:
        root = st.sidebar.text_input("Spark export folder", os.environ.get("ANALYTICS_OUTPUT", "analytics-output"))
        tables = read_exports(root)
except Exception:
    st.error("Unable to read analytics. Check the selected folder or MongoDB connection and server logs.")
    st.stop()
history = tables["historical_metrics"]
if history.empty:
    st.info('No historical results yet. Run: sbt "runMain HistoricalAnalysis" and select its output folder.')
    st.stop()
dataset = st.sidebar.selectbox("Dataset SHA-256", sorted(history.dataset_id.unique()))
tables = filter_dataset(tables, dataset)
history = tables["historical_metrics"]
selected = st.sidebar.multiselect("Campaigns (empty selects all)", sorted(history.campaign.astype(str).unique()))
if selected:
    for name, frame in tables.items():
        if not frame.empty and "campaign" in frame:
            tables[name] = frame[frame.campaign.astype(str).isin(selected)].copy()
history = tables["historical_metrics"]
counts = history[["impressions", "clicks", "conversions"]].sum()
a, b, c, d = st.columns(4)
a.metric("Impressions", f'{counts.impressions:,.0f}')
b.metric("Clicks", f'{counts.clicks:,.0f}')
c.metric("Conversions", f'{counts.conversions:,.0f}')
d.metric("Weighted CTR", f'{counts.clicks / counts.impressions:.2%}' if counts.impressions else "Undefined")
st.caption("Observed CVR proxy = conversion events / click events; delayed conversions can cross windows and this is not a cohort conversion rate. Unique users are per campaign and cannot be summed into a global audience.")
ht, wt, at, bt = st.tabs(["Historical", "Event windows", "Alerts", "Exact vs HLL++"])
with ht:
    ranking = st.selectbox("Rank campaigns by", ["impressions", "ctr", "observed_cvr_proxy", "unique_impression_users"])
    ranked = history.sort_values([ranking, "campaign"], ascending=[False, True])
    st.bar_chart(ranked.head(20).set_index("campaign")[[ranking]])
    st.dataframe(ranked, hide_index=True)
    st.download_button("Download historical metrics", history.to_csv(index=False), "campaign_metrics.csv")
with wt:
    mode = st.radio("Window source", ["Batch reference", "Streaming"], horizontal=True)
    frame = tables["window_metrics" if mode == "Batch reference" else "streaming_metrics"]
    if frame.empty:
        st.info("No streaming results stored yet. Connect Shahd's foreachBatch output to MongoStorage.writeStreamingBatch." if mode == "Streaming" else "No batch window export found.")
    else:
        st.caption("Five-minute event-time windows. Batch reference is an offline replay reference. Streaming shows stored aggregates; press Refresh for new writes.")
        start, end = int(frame.window_start_seconds.min()), int(frame.window_end_seconds.max())
        low, high = st.slider("Relative dataset time (seconds)", start, end, (start, end))
        frame = frame[(frame.window_start_seconds < high) & (frame.window_end_seconds > low)]
        totals = frame.groupby("window_start_seconds")[["impressions", "clicks", "conversions"]].sum()
        totals.index = pd.to_datetime(totals.index, unit="s", utc=True)
        st.line_chart(totals)
        st.dataframe(frame, hide_index=True)
with at:
    st.caption("Threshold evaluations include inactive rules. Conversion alerts wait for the configured event-time grace period; this reduces premature alerts but does not establish attribution.")
    frame = tables["alerts"]
    if frame.empty:
        st.info("No alert evaluations found.")
    else:
        active = st.checkbox("Active only", value=True)
        st.dataframe(frame[frame.active == True] if active else frame, hide_index=True)
with bt:
    trials = tables["benchmark_trials"]
    comparison = tables["benchmark_counts"]
    if trials.empty or comparison.empty:
        st.info('Run: sbt "runMain DistinctBenchmark"')
    else:
        run = st.selectbox("Benchmark run", sorted(trials.run_id.unique()))
        trials = trials[trials.run_id == run]
        comparison = comparison[comparison.run_id == run]
        st.dataframe(trials.groupby("algorithm").agg(median_ms=("elapsed_ms", "median"),
            median_cpu_ms=("process_cpu_ms", "median"), max_observed_heap_bytes=("heap_used_after_bytes", "max")), hide_index=False)
        st.caption("Heap measurements are JVM-wide post-query snapshots, not per-algorithm peak memory. Trials alternate order after warmup on the same cached input. RSD is a statistical target, not a per-campaign error bound.")
        st.dataframe(comparison, hide_index=True)
        st.dataframe(trials, hide_index=True)
