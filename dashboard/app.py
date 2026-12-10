"""C09: real CampaignIQ analytics. This app never creates sample metrics or writes to MongoDB."""
import hashlib
import os
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

from data import Repository, DataError, aggregate_windows, csv_bytes, read_time, select_windows, totals, trend, with_rates

st.set_page_config(page_title="CampaignIQ · Campaign intelligence", page_icon=":material/monitoring:", layout="wide")
st.markdown("""
<style>
.block-container{max-width:1280px;padding-top:4.5rem;padding-bottom:3rem}
[data-testid="stMetric"]{background:var(--secondary-background-color);border:1px solid color-mix(in srgb,currentColor 10%,transparent);border-radius:16px;padding:16px 18px}
[data-testid="stMetricLabel"]{font-weight:400}
[data-testid="stMetricValue"]{font-variant-numeric:tabular-nums}
[data-testid="stSidebar"]{border-right:1px solid color-mix(in srgb,currentColor 8%,transparent)}
[data-testid="stHeadingWithActionElements"] h1{letter-spacing:-.04em;font-size:clamp(1.7rem,3vw,2.5rem) !important;line-height:1.2}h2,h3{letter-spacing:-.02em}
[data-testid="stVerticalBlockBorderWrapper"]{border-radius:16px}
</style>
""", unsafe_allow_html=True)

with st.sidebar:
    st.markdown("## :material/monitoring: CampaignIQ")
    st.caption("CAMPAIGN INTELLIGENCE")
    st.divider()
    page = st.radio("Workspace", ["Overview", "Campaign details", "Compare campaigns", "Alerts", "Benchmarks"], key="workspace")
    st.divider()
    source = st.radio("Data source", ["Spark exports", "MongoDB"], key="data_source")
    mode = st.radio("Analysis mode", ["Historical", "Streaming"], key="analysis_mode")
    if source == "Spark exports":
        root = st.text_input("Export folder", os.environ.get("ANALYTICS_OUTPUT", "analytics-output"))
    else:
        root = os.environ.get("ANALYTICS_OUTPUT", "analytics-output")
        st.caption("Connection configured through MONGO_URI and MONGO_DATABASE.")
    auto = st.toggle("Refresh every 10 seconds", value=False, disabled=source != "MongoDB", key="auto_refresh")
    st.button("Refresh now", icon=":material/refresh:", key="manual_refresh")
    st.divider()
    st.caption("Real results only. Campaign IDs are anonymized. Dataset time is relative, not today's advertising calendar.")

repository = Repository(source=source, root=root, uri=os.environ.get("MONGO_URI", "mongodb://localhost:27018"),
                        database=os.environ.get("MONGO_DATABASE", "campaigniq"))

LABELS = {"impressions": "Impressions", "clicks": "Clicks", "conversions": "Observed conversions", "ctr": "CTR",
          "observed_cvr_proxy": "Observed CVR proxy", "unique_impression_users": "Unique impression users",
          "total_cost": "Relative cost", "campaign": "Campaign ID", "status": "State"}
RULES = {"low_ctr": "Low CTR", "low_observed_cvr": "Low observed CVR", "clicks_without_conversions": "Clicks without conversions"}
STATUS = {"active": "Active", "clear": "Clear", "pending": "Pending conversions", "insufficient_data": "Insufficient data"}


def percent(value):
    return "Undefined" if value is None or pd.isna(value) else f"{value:.2%}"


def display_table(frame, key=None):
    configs = {
        "campaign": st.column_config.TextColumn("Campaign ID"),
        "ctr": st.column_config.TextColumn("CTR"),
        "observed_cvr_proxy": st.column_config.TextColumn("Observed CVR proxy"),
        "relative_error": st.column_config.TextColumn("Relative error"),
        "rsd": st.column_config.TextColumn("Target RSD"),
        "total_cost": st.column_config.NumberColumn("Relative cost", format="%.6f"),
    }
    shown = frame.copy()
    for field in ("ctr", "observed_cvr_proxy", "relative_error", "rsd"):
        if field in shown:
            shown[field] = shown[field].map(percent)
    for field, names in (("rule", RULES), ("status", STATUS)):
        if field in shown:
            shown[field] = shown[field].map(lambda value: names.get(value, value))
    for field in ("impressions", "clicks", "conversions", "unique_impression_users"):
        configs[field] = st.column_config.NumberColumn(LABELS[field], format="%d")
    st.dataframe(shown, hide_index=True, width="stretch", column_config=configs, key=key)


def summary(metrics):
    values = totals(metrics)
    for column, field in zip(st.columns(4), ["impressions", "clicks", "conversions", "ctr"]):
        column.metric(LABELS[field], percent(values[field]) if field == "ctr" else f"{values[field]:,}")
    st.caption(f"Observed CVR proxy: {percent(values['observed_cvr_proxy'])} · Ratios use summed counts. Cost values are relative indicators; no revenue or ROAS is inferred.")


def metric_chart(windows, key):
    if windows.empty:
        st.info("No window data is available for this selection.")
        return
    left, right = st.columns([2, 1])
    with left:
        field = st.selectbox("Trend metric", ["impressions", "clicks", "conversions", "ctr", "observed_cvr_proxy"],
                             format_func=LABELS.get, index=1, key=key + "_metric")
    with right:
        bucket = st.selectbox("Time grouping", ["Dataset day", "Dataset hour", "5-minute window"], key=key + "_grain")
    values = trend(windows, {"Dataset day": 86400, "Dataset hour": 3600, "5-minute window": 300}[bucket])
    # Points preserve sparse observations; no interpolated claim that unsampled periods were observed.
    chart = alt.Chart(values).mark_circle(size=55, opacity=.8, color="#7650D5").encode(
        x=alt.X("period_seconds:Q", title="Relative dataset seconds", scale=alt.Scale(zero=False)),
        y=alt.Y(f"{field}:Q", title=LABELS[field], axis=alt.Axis(format=".1%") if field in ("ctr", "observed_cvr_proxy") else alt.Axis(format="~s")),
        tooltip=[alt.Tooltip("period_seconds:Q", title="Period starts (seconds)"),
                 alt.Tooltip(f"{field}:Q", title=LABELS[field], format=".4f"),
                 alt.Tooltip("impressions:Q"), alt.Tooltip("clicks:Q"), alt.Tooltip("conversions:Q")],
    ).properties(height=240).interactive()
    # Limit rendering density by requiring a coarser grouping; never silently sample chart records.
    if len(values) > 4000:
        st.info("Choose an hour or day grouping to plot this time range; the full table/export remains available.")
    else:
        st.altair_chart(chart, width="stretch")
    st.caption("Each dot is a period with stored events. Missing periods are not filled with invented zeros. Conversion ratios describe observed events, not a matched customer funnel.")


def render_alerts(repo, dataset, origin, campaigns):
    st.subheader("Signals that deserve a closer look")
    alerts = repo.read("alerts", dataset, origin)
    if alerts.empty:
        st.info("No C08 evaluations for this dataset/source. Run GenerateAlerts ... --store or StreamingAlerts; file mode reads the GenerateAlerts export.")
        return
    if campaigns:
        alerts = alerts[alerts.campaign.isin(campaigns)]
    statuses = st.multiselect("Alert states", list(STATUS), default=["active", "pending"], format_func=STATUS.get)
    rules = st.multiselect("Alert rules", list(RULES), format_func=RULES.get, placeholder="All rules")
    active = alerts[alerts.active]
    a, b, c = st.columns(3)
    a.metric("Active rule evaluations", len(active))
    b.metric("Campaigns with an active rule", active.campaign.nunique())
    c.metric("Pending conversion evaluations", int(alerts.status.eq("pending").sum()))
    cutoffs = alerts.observed_through_seconds
    if not alerts.empty:
        st.caption(f"Campaign-level snapshot scope · Observation cutoff: {int(cutoffs.min()):,}–{int(cutoffs.max()):,} dataset seconds. Alerts retain their original campaign scope and are not recomputed from a chart time filter.")
    shown = alerts[alerts.status.isin(statuses)]
    if rules:
        shown = shown[shown.rule.isin(rules)]
    if shown.empty:
        st.info("No evaluations match these state/rule filters.")
    else:
        columns = [f for f in ("campaign", "rule", "status", "impressions", "clicks", "conversions", "observed_value", "minimum_count", "threshold", "conversion_grace_seconds", "observed_through_seconds", "explanation") if f in shown]
        display_table(shown[columns].sort_values(["campaign", "rule"]))
        st.download_button("Download filtered alert evaluations", csv_bytes(shown), "campaigniq-alerts.csv", "text/csv")
    st.caption("Summary counts cover all rules/states for the selected campaigns; state/rule filters affect the table and download. Thresholds and grace come from stored C08 evaluations. Pending is not a confirmed problem; clear is different from insufficient data. Conversion delay can change these results.")


def render_benchmarks(repo):
    st.title("Exact counts. Measured tradeoffs.")
    st.caption("ENGINEERING BENCHMARKS · Real C04/C05 outputs")
    datasets = repo.datasets("benchmark_trials")
    if not datasets:
        st.info('No benchmark output. Run sbt "runMain DistinctBenchmark", then select its exports or store them in MongoDB.')
        return
    dataset = st.selectbox("Benchmark dataset", datasets)
    trials = repo.read("benchmark_trials", dataset)
    counts = repo.read("benchmark_counts", dataset)
    runs = sorted(trials.run_id.unique())
    run = st.selectbox("Benchmark run", runs)
    trials = trials[trials.run_id.eq(run)]
    counts = counts[counts.run_id.eq(run)] if not counts.empty else counts
    if counts.empty:
        st.info("No campaign counts match this run. Trials alone cannot establish approximation error.")
    a, b, c, d = st.columns(4)
    medians = trials.groupby("algorithm").elapsed_ms.median()
    a.metric("Exact median", f"{medians['exact']:.2f} ms" if "exact" in medians else "Unavailable")
    b.metric("HLL++ median", f"{medians['hll']:.2f} ms" if "hll" in medians else "Unavailable")
    c.metric("Mean relative error", percent(counts.relative_error.mean()) if not counts.empty else "Unavailable")
    d.metric("Maximum relative error", percent(counts.relative_error.max()) if not counts.empty else "Unavailable")
    st.caption(f"Dataset and run are selected independently of the historical/streaming view. Input: {int(trials.input_rows.iloc[0]):,} impression rows · RSD: {trials.rsd.iloc[0]:.0%} · {len(trials)} recorded trials.")
    st.altair_chart(alt.Chart(trials).mark_circle(size=100).encode(
        x=alt.X("trial:O", title="Trial"), y=alt.Y("elapsed_ms:Q", title="Elapsed time (ms)"),
        color=alt.Color("algorithm:N", title="Algorithm", scale=alt.Scale(domain=["exact", "hll"], range=["#7650D5", "#228D79"])),
        tooltip=["algorithm:N", "trial:O", "elapsed_ms:Q", "process_cpu_ms:Q"],
    ).properties(height=230), width="stretch")
    st.caption("Both algorithms use the same cached input after warmup, with alternating trial order. Heap readings are JVM-wide post-query snapshots, not isolated algorithm peak memory. RSD is not a per-campaign error guarantee.")
    if not counts.empty:
        options = sorted(counts.campaign.unique())
        chosen = st.multiselect("Benchmark campaigns", options, placeholder="All benchmark campaigns")
        comparison = counts[counts.campaign.isin(chosen)] if chosen else counts
        display_table(comparison[["campaign", "exact_users", "approx_users", "relative_error", "rsd"]])
        st.download_button("Download benchmark comparison", csv_bytes(comparison), "campaigniq-benchmark.csv", "text/csv")
    with st.expander("Runtime and resource evidence"):
        display_table(trials)


@st.fragment(run_every=10 if auto and source == "MongoDB" else None)
def workspace():
    try:
        if page == "Benchmarks":
            render_benchmarks(repository)
            st.caption(f"Read at {read_time()} · read-only source")
            return
        streaming = mode == "Streaming"
        if streaming and source != "MongoDB":
            st.title("Streaming, connected to real results.")
            st.info("Choose MongoDB to inspect C07 streaming snapshots. Spark window exports are offline batch references and are not shown as a live stream.")
            return
        name = "streaming_metrics" if streaming else "historical_metrics"
        origin = "streaming" if streaming else "historical"
        discovery = "alerts" if page == "Alerts" else name
        datasets = repository.datasets(discovery, origin)
        st.caption(f"CAMPAIGN INTELLIGENCE / {mode.upper()}")
        st.title({"Overview": "A clearer view of every campaign.", "Campaign details": "Look closer. Understand the signals.",
                  "Compare campaigns": "Put campaign performance side by side.", "Alerts": "Know where to look next."}[page])
        st.caption("Real Criteo results · anonymized campaigns · relative dataset time")
        if not datasets:
            st.info("No streaming snapshots yet. Start C07 with Shahd's aggregate stream and this MongoDB database." if streaming else
                    'No results for this view. Run HistoricalAnalysis and GenerateAlerts, then select their export folder or store the results in MongoDB.')
            return
        identity = hashlib.sha256(f"{source}:{mode}:{page}".encode()).hexdigest()[:10]
        dataset = st.selectbox("Dataset namespace", datasets, key="dataset_" + identity)
        prefix = hashlib.sha256(f"{source}:{mode}:{dataset}:{page}".encode()).hexdigest()[:12]
        if page == "Alerts":
            frame = repository.read("alerts", dataset, origin)
            options = sorted(frame.campaign.unique()) if not frame.empty else []
            campaigns = st.multiselect("Campaigns", options, placeholder="All campaigns", key="campaigns_" + prefix)
            render_alerts(repository, dataset, origin, campaigns)
            st.caption(f"Read at {read_time()} · C08 campaign-level evaluations")
            return
        base = repository.read(name, dataset, origin)
        windows = base.copy() if streaming else repository.read("window_metrics", dataset, "batch_reference")
        if base.empty:
            st.info("The selected namespace has no matching metrics.")
            return
        options = sorted(base.campaign.unique())
        campaigns = st.multiselect("Campaigns", options, placeholder="All campaigns", key="campaigns_" + prefix)
        full = True
        bounds = None
        if not windows.empty:
            start, end = int(windows.window_start_seconds.min()), int(windows.window_end_seconds.max())
            full = st.toggle("Use full event-time range", True, key="full_" + prefix)
            if not full:
                bounds = st.slider("Relative event-time range (seconds; end exclusive)", start, end, (start, end), step=300, key="range_" + prefix)
            st.caption(f"Stored windows span {start:,}–{end:,} relative seconds. Dates derived from this dataset are in 1970, not the current calendar.")
        selected_windows = select_windows(windows, campaigns, bounds) if not windows.empty else windows
        if streaming or not full:
            metrics = aggregate_windows(selected_windows)
        else:
            metrics = with_rates(base[base.campaign.isin(campaigns)] if campaigns else base)
        if metrics.empty:
            st.info("No complete windows match the selected campaigns and time range.")
            return
        summary(metrics)
        if streaming:
            st.caption(f"Streaming snapshots · latest stored batch ID: {int(base.batch_id.max()):,} · refreshed from MongoDB, not from generated demo data. Windows may briefly reflect a batch being written.")
        if page == "Overview":
            with st.container(border=True):
                st.subheader("Performance over dataset time")
                metric_chart(selected_windows, prefix)
            st.subheader("Campaign performance")
            rank = st.selectbox("Rank by", ["conversions", "impressions", "ctr", "observed_cvr_proxy"], format_func=LABELS.get)
            ranked = metrics.sort_values([rank, "campaign"], ascending=[False, True], na_position="last")
            columns = [c for c in ("campaign", "impressions", "clicks", "conversions", "ctr", "observed_cvr_proxy", "unique_impression_users", "total_cost") if c in ranked]
            display_table(ranked[columns])
            st.caption("Rates alone do not establish campaign quality; compare sample size and campaign objectives. Campaign names, client names and revenue are not available in this dataset.")
            st.download_button("Download scoped campaign metrics", csv_bytes(ranked[columns]), "campaigniq-campaigns.csv", "text/csv")
        elif page == "Campaign details":
            campaign = st.selectbox("Campaign to inspect", sorted(metrics.campaign.unique()))
            detail = metrics[metrics.campaign.eq(campaign)].iloc[0]
            left, right = st.columns(2)
            with left, st.container(border=True):
                st.subheader("Observed outcomes")
                st.metric("Observed CVR proxy", percent(detail.observed_cvr_proxy))
                st.caption("Conversions / clicks; delayed events can cross periods. This is not a matched attribution funnel.")
                st.metric("Relative impression cost", f"{detail.total_cost:.6f}")
            with right, st.container(border=True):
                st.subheader("Audience and repetition")
                if "unique_impression_users" in metrics:
                    users = int(detail.unique_impression_users)
                    st.metric("Unique impression users", f"{users:,}")
                    st.metric("Impressions / unique user", f"{detail.impressions/users:.2f}" if users else "Undefined")
                    st.caption("Exact audience within the historical dataset and this campaign; not a global audience total.")
                else:
                    st.info("A campaign audience cannot be reconstructed by summing window-level unique counts or HLL estimates.")
                    st.caption("Per-window unique counts and their method remain available below.")
            detail_windows = selected_windows[selected_windows.campaign.eq(campaign)] if not selected_windows.empty else selected_windows
            metric_chart(detail_windows, prefix + "_details")
            with st.expander("Stored window metrics"):
                display_table(detail_windows)
        elif page == "Compare campaigns":
            available = metrics.sort_values("conversions", ascending=False).campaign.tolist()
            if len(available) < 2:
                st.info("Select at least two campaigns, or leave the Campaigns filter empty to compare all available campaigns.")
            else:
                a, b = st.columns(2)
                first = a.selectbox("First campaign", available)
                second = b.selectbox("Second campaign", [c for c in available if c != first])
                comparison = metrics.set_index("campaign").loc[[first, second]]
                fields = [c for c in ("impressions", "clicks", "conversions", "ctr", "observed_cvr_proxy", "unique_impression_users", "total_cost") if c in comparison]
                table = comparison[fields].T.astype(object)
                for field in fields:
                    if field in ("ctr", "observed_cvr_proxy"):
                        table.loc[field] = table.loc[field].map(percent)
                    elif field == "total_cost":
                        table.loc[field] = table.loc[field].map(lambda value: f"{value:.6f}")
                    else:
                        table.loc[field] = table.loc[field].map(lambda value: f"{int(value):,}")
                table.index = table.index.map(LABELS.get)
                st.dataframe(table.rename_axis("Metric").reset_index(), hide_index=True, width="stretch")
                st.caption("Same dataset and selected event-time range. Campaign objectives are unknown; this comparison is evidence for review, not an automatic budget recommendation.")
        if "unique_impression_users" not in metrics:
            st.caption("Unique users and frequency are omitted at this scope: per-window audiences overlap and cannot be added.")
        with st.expander("Data provenance and scope"):
            st.write({"dataset_namespace": dataset, "source": source, "mode": mode, "campaigns_in_scope": len(metrics),
                      "window_records_in_scope": len(selected_windows), "scope": "Full dataset" if full else "Selected complete windows"})
        st.caption(f"Read at {read_time()} · read-only · {'auto-refresh every 10 seconds' if auto and source == 'MongoDB' else 'manual refresh'}")
    except DataError as exc:
        st.error(str(exc))


workspace()
