"""C09 checks against real persisted C07/C08 results and an isolated fixture database."""
import os
from pathlib import Path
import sys
import uuid

ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)
sys.path.insert(0, str(ROOT / 'dashboard'))
from pymongo import MongoClient, ReplaceOne
from streamlit.testing.v1 import AppTest
from data import Repository, KEYS, totals, aggregate_windows
from test_dashboard import widget, clean

assert os.environ.get('TEST_MONGO') == 'true'
uri = os.environ.get('MONGO_URI', 'mongodb://127.0.0.1:27028')
database = os.environ.get('MONGO_DATABASE', 'campaigniq_c09_test_' + uuid.uuid4().hex[:8])
assert 'test' in database
os.environ['MONGO_URI'], os.environ['MONGO_DATABASE'] = uri, database
app_path = str(ROOT / 'dashboard/app.py')
client = MongoClient(uri, serverSelectionTimeoutMS=3000)
try:
    db = client[database]
    exports = Repository()
    for name in ('historical_metrics', 'window_metrics', 'alerts', 'benchmark_counts', 'benchmark_trials'):
        frame = exports.read(name)
        rows = frame.astype(object).where(frame.notna(), None).to_dict('records')
        writes = [ReplaceOne({key: row[key] for key in KEYS[name]}, row, upsert=True) for row in rows]
        db[name].bulk_write(writes)
    # Reuse genuine C07 window documents and matching C08 evaluations from the earlier passed integration test.
    fixture_database = os.environ.get('C09_STREAM_FIXTURE_DATABASE', 'campaigniq_c08_test')
    source = client[fixture_database]
    namespaces = sorted(source.streaming_metrics.distinct('dataset_id'))
    assert namespaces, 'Run C08 AlertChecks once to prepare real streaming test output.'
    namespace = namespaces[-1]
    stream_rows = list(source.streaming_metrics.find({'dataset_id': namespace}, {'_id': 0}))
    stream_alerts = list(source.alerts.find({'dataset_id': namespace}, {'_id': 0}))
    assert len(stream_rows) == 10414 and len(stream_alerts) == 1911
    # First read sees part of the real persisted snapshot; refresh sees the remaining real documents.
    halfway = len(stream_rows) // 2
    def put(rows):
        db.streaming_metrics.bulk_write([ReplaceOne({k: r[k] for k in KEYS['streaming_metrics']}, r, upsert=True) for r in rows])
    # Use a new dedicated database name per invocation to keep the initial partial snapshot deterministic.
    assert db.streaming_metrics.count_documents({}) == 0, 'Choose a fresh C09 test database for this test.'
    put(stream_rows[:halfway])
    db.alerts.bulk_write([ReplaceOne({k: r[k] for k in KEYS['alerts']}, r, upsert=True) for r in stream_alerts])
    repo = Repository(source='MongoDB', uri=uri, database=database)
    hist = repo.read('historical_metrics')
    assert len(hist) == 637 and totals(hist)['impressions'] == 10000
    app = AppTest.from_file(app_path).run(timeout=45)
    widget(app, 'radio', 'Data source').set_value('MongoDB').run(timeout=45)
    clean(app)
    assert [m.value for m in app.metric[:3]] == ['10,000','3,615','517']
    widget(app, 'radio', 'Analysis mode').set_value('Streaming').run(timeout=45)
    clean(app)
    first_count = int(app.metric[0].value.replace(',',''))
    assert first_count == sum(r['impressions'] for r in stream_rows[:halfway])
    put(stream_rows[halfway:])
    widget(app, 'button', 'Refresh now').click().run(timeout=45)
    clean(app)
    assert [m.value for m in app.metric[:3]] == ['10,000','3,615','517']
    from bson.json_util import dumps
    import hashlib
    def fingerprint():
        return {name: hashlib.sha256(''.join(sorted(dumps(row, sort_keys=True) for row in db[name].find())).encode()).hexdigest()
                for name in ('historical_metrics', 'window_metrics', 'streaming_metrics', 'alerts', 'benchmark_counts', 'benchmark_trials')}
    before_ui = fingerprint()
    widget(app, 'toggle', 'Refresh every 10 seconds').set_value(True).run(timeout=45)
    clean(app)
    assert any('auto-refresh every 10 seconds' in caption.value for caption in app.caption)
    widget(app, 'radio', 'Workspace').set_value('Campaign details').run(timeout=45)
    clean(app)
    assert not any(m.label == 'Unique impression users' for m in app.metric)
    assert any('cannot be reconstructed' in item.value for item in app.info)
    widget(app, 'radio', 'Workspace').set_value('Alerts').run(timeout=45)
    clean(app)
    assert app.metric[0].value == '42'
    widget(app, 'radio', 'Workspace').set_value('Benchmarks').run(timeout=45)
    clean(app)
    selected_run = widget(app, 'selectbox', 'Benchmark run').value
    recorded = exports.read('benchmark_trials')
    exact = recorded[(recorded.run_id == selected_run) & (recorded.algorithm == 'exact')].elapsed_ms.median()
    assert app.metric[0].value == f'{exact:.2f} ms'
    assert db.streaming_metrics.count_documents({}) == 10414
    assert db.historical_metrics.count_documents({}) == 637
    assert fingerprint() == before_ui, 'Dashboard changed stored analytics'
    print('PASS MongoDB read-only fingerprints for every analytics collection')
    print('PASS MongoDB historical metrics, genuine C07/C08 results, manual refresh after real writes, auto-refresh toggle, non-additive streaming audiences, alert isolation and benchmarks')
    # Streaming-only database is supported even without historical exports/collections.
    os.environ['MONGO_DATABASE'] = fixture_database
    standalone = AppTest.from_file(app_path).run(timeout=45)
    widget(standalone, 'radio', 'Data source').set_value('MongoDB').run(timeout=45)
    widget(standalone, 'radio', 'Analysis mode').set_value('Streaming').run(timeout=45)
    clean(standalone)
    assert standalone.metric[0].value == '10,000'
    os.environ['MONGO_URI'] = 'mongodb://127.0.0.1:1'
    offline = AppTest.from_file(app_path).run(timeout=45)
    widget(offline, 'radio', 'Data source').set_value('MongoDB').run(timeout=45)
    assert not offline.exception and any('MongoDB could not be read' in e.value for e in offline.error)
    assert not any('127.0.0.1:1' in e.value for e in offline.error)
    print('PASS streaming-only database and safe unavailable-server state without fabricated fallback data')
finally:
    client.close()
