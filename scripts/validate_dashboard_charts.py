"""Validate serialized Vega/Arrow chart values against raw real events and recorded trials."""
import collections
import io
import json
import math
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)
sys.path.insert(0, str(ROOT / 'dashboard'))
import pandas as pd
import pyarrow.ipc as ipc
from streamlit.testing.v1 import AppTest
from test_dashboard import clean, widget
from data import Repository


def payload(app):
    charts = list(app.get('vega_lite_chart'))
    assert len(charts) == 1, f'Expected one chart, found {len(charts)}'
    proto = charts[0].proto
    spec = json.loads(proto.spec)
    dataset = next(d for d in proto.datasets if d.name == spec['data']['name'])
    rows = ipc.open_stream(io.BytesIO(dataset.data.data)).read_all().to_pandas()
    return spec, rows


events = [json.loads(line) for line in Path('dataset/campaign_events.jsonl').read_text().splitlines()]
app = AppTest.from_file(str(ROOT / 'dashboard/app.py')).run(timeout=45)
clean(app)

def verify_events(grain, campaign=None, bounds=None):
    spec, rows = payload(app)
    expected = collections.defaultdict(collections.Counter)
    for event in events:
        if campaign and event['campaign'] != campaign:
            continue
        start = event['event_time_seconds'] // 300 * 300
        if bounds and not (start >= bounds[0] and start + 300 <= bounds[1]):
            continue
        expected[start // grain * grain][event['event_type']] += 1
    assert set(rows.period_seconds) == set(expected), 'Chart invented or dropped periods'
    y = spec['encoding']['y']['field']
    for _, row in rows.iterrows():
        count = expected[row.period_seconds]
        assert (row.impressions, row.clicks, row.conversions) == (count['impression'], count['click'], count['conversion'])
        if y in ('ctr', 'observed_cvr_proxy'):
            numerator, denominator = (count['click'], count['impression']) if y == 'ctr' else (count['conversion'], count['click'])
            value = numerator / denominator if denominator else None
            assert pd.isna(row[y]) if value is None else math.isclose(row[y], value)
    assert {'impressions', 'clicks', 'conversions'} <= {v['field'] for v in spec['encoding']['tooltip']}
    return len(rows)

periods = verify_events(86400)
widget(app, 'selectbox', 'Trend metric').set_value('ctr').run(timeout=45)
clean(app); verify_events(86400)
widget(app, 'multiselect', 'Campaigns').select('30801593').run(timeout=45)
widget(app, 'selectbox', 'Time grouping').set_value('Dataset hour').run(timeout=45)
clean(app); verify_events(3600, '30801593')
widget(app, 'toggle', 'Use full event-time range').set_value(False).run(timeout=45)
widget(app, 'slider', 'Relative event-time range (seconds; end exclusive)').set_value((0, 300000)).run(timeout=45)
clean(app); verify_events(3600, '30801593', (0, 300000))
widget(app, 'radio', 'Workspace').set_value('Campaign details').run(timeout=45)
widget(app, 'selectbox', 'Campaign to inspect').set_value('30801593').run(timeout=45)
widget(app, 'selectbox', 'Trend metric').set_value('observed_cvr_proxy').run(timeout=45)
clean(app); verify_events(86400, '30801593')
print(f'PASS actual Arrow/Vega chart payloads: {periods} observed daily periods, raw-event counts, weighted rates, missing periods, campaign/hour/time filters and detail CVR null denominators')
widget(app, 'radio', 'Workspace').set_value('Benchmarks').run(timeout=45)
clean(app)
spec, rows = payload(app)
trials = Repository().read('benchmark_trials')
run = widget(app, 'selectbox', 'Benchmark run').value
expected = trials[trials.run_id == run]
assert len(rows) == len(expected)
for row in rows.to_dict('records'):
    stored = expected[(expected.algorithm == row['algorithm']) & (expected.trial == row['trial'])].iloc[0]
    assert row['elapsed_ms'] == stored.elapsed_ms and row['process_cpu_ms'] == stored.process_cpu_ms
assert spec['encoding']['y']['field'] == 'elapsed_ms'
assert spec['encoding']['color']['field'] == 'algorithm'
print('PASS benchmark chart uses every recorded trial, correct runtime units and algorithm identity')
