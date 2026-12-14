"""Real Kafka -> production Spark entry point -> MongoDB -> actual Streamlit app.

Requires running local Kafka/MongoDB, KAFKA_HOME and TEST_MONGO=true.
Creates a unique topic, database and checkpoints; never touches normal datasets.
"""
import collections
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import uuid

ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)
sys.path.insert(0, str(ROOT / 'dashboard'))
from pymongo import MongoClient
from streamlit.testing.v1 import AppTest
from data import Repository, totals, aggregate_windows

assert os.environ.get('TEST_MONGO') == 'true'
run_id = uuid.uuid4().hex[:10]
folder = ROOT / 'analytics-output/live-e2e' / run_id
folder.mkdir(parents=True)
database = 'campaigniq_live_test_' + run_id
topic = 'campaigniq-live-test-' + run_id
namespace = 'live-' + run_id
uri = os.environ.get('MONGO_URI', 'mongodb://127.0.0.1:27038')
bootstrap = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', '127.0.0.1:19092')
env = {**os.environ, 'SPARK_LOCAL_IP': '127.0.0.1', 'SPARK_MASTER': 'local[2]',
       'MONGO_URI': uri, 'MONGO_DATABASE': database, 'KAFKA_BOOTSTRAP_SERVERS': bootstrap,
       'KAFKA_TOPIC': topic, 'KAFKA_MAX_OFFSETS_PER_TRIGGER': '100000',
       'STREAM_SOURCE': 'kafka', 'STREAM_SINK': 'mongo', 'STREAM_DATASET_ID': namespace,
       'STREAM_CHECKPOINT_PATH': str(folder / 'checkpoints'), 'STREAM_AVAILABLE_NOW': 'true',
       'KAFKA_MAX_EVENTS': '2147483647', 'KAFKA_REPLAY_ENABLED': 'false'}
for key in list(env):
    if key.startswith('ALERT_'):
        del env[key]

def command(label, args, timeout=300, extra=None, success=True):
    with (folder / (label + '.log')).open('w') as log:
        p = subprocess.run(args, cwd=ROOT, env={**env, **(extra or {})}, stdout=log,
                           stderr=subprocess.STDOUT, timeout=timeout)
    assert (p.returncode == 0) == success, (folder / (label + '.log')).read_text()[-6000:]

command('topic', [str(Path(os.environ['KAFKA_HOME']) / 'bin/kafka-topics.sh'),
    '--bootstrap-server', bootstrap, '--create', '--topic', topic,
    '--partitions', '3', '--replication-factor', '1'])
raw = (ROOT / 'dataset/campaign_events.jsonl').read_text().splitlines()
events = [json.loads(x) for x in raw]
client = MongoClient(uri, serverSelectionTimeoutMS=3000)
db = client[database]
report = {'status': 'running', 'topic': topic, 'database': database, 'namespace': namespace,
          'input_sha256': hashlib.sha256((ROOT / 'dataset/campaign_events.jsonl').read_bytes()).hexdigest(),
          'partitions': 3, 'stages': []}

def check(records):
    groups = collections.defaultdict(list)
    campaigns = collections.defaultdict(list)
    for e in records:
        groups[(e['campaign'], e['event_time_seconds'] // 300 * 300)].append(e)
        campaigns[e['campaign']].append(e)
    stored = list(db.streaming_metrics.find({'dataset_id': namespace}))
    assert len(stored) == len(groups)
    assert len({(r['campaign'], r['window_start_seconds']) for r in stored}) == len(stored)
    for r in stored:
        es = groups[(r['campaign'], r['window_start_seconds'])]
        counts = collections.Counter(e['event_type'] for e in es)
        assert all(r[k] == counts[t] for k, t in [('impressions','impression'),('clicks','click'),('conversions','conversion')])
        assert math.isclose(r['total_cost'], sum(e['cost'] for e in es if e['event_type']=='impression'), abs_tol=1e-10)
        assert r['window_end_seconds'] == r['window_start_seconds'] + 300
        assert r['unique_users_method'] == 'hll'
        if counts['impression'] == 0:
            assert r['unique_impression_users'] == 0
        assert r['observed_through_seconds'] == max(e['event_time_seconds'] for e in es)
    alerts = list(db.alerts.find({'dataset_id': namespace}))
    assert len(alerts) == 3 * len(campaigns)
    cutoff = max(e['event_time_seconds'] for e in records)
    for r in alerts:
        es = campaigns[r['campaign']]
        c = collections.Counter(e['event_type'] for e in es)
        imp, clicks, conv = c['impression'], c['click'], c['conversion']
        assert (r['impressions'], r['clicks'], r['conversions']) == (imp, clicks, conv)
        last = max((e['event_time_seconds'] for e in es if e['event_type']=='impression'), default=None)
        mature = last is not None and cutoff-last >= r['conversion_grace_seconds']
        if r['rule']=='low_ctr':
            eligible, ready, value = imp >= r['minimum_count'], True, clicks/imp if imp else None
            active = value is not None and value < r['threshold']
        elif r['rule']=='low_observed_cvr':
            eligible, ready, value = clicks >= r['minimum_count'], mature, conv/clicks if clicks else None
            active = value is not None and value < r['threshold']
        else:
            eligible, ready, value, active = clicks >= r['minimum_count'], mature, conv, conv == 0
        status = 'insufficient_data' if not eligible else 'pending' if not ready else 'active' if active else 'clear'
        assert r['status'] == status and r['active'] == (status == 'active')
        assert r['observed_through_seconds'] == cutoff
    return len(stored), len(alerts)

def fingerprint():
    from bson.json_util import dumps
    return {name: hashlib.sha256(''.join(sorted(dumps(x,sort_keys=True) for x in db[name].find())).encode()).hexdigest()
            for name in ('streaming_metrics','alerts')}

def consume(label):
    command(label, ['sbt', '-batch', 'runMain CampaignIQStreaming kafka'],
            extra={'STREAM_PROGRESS_PATH': str(folder / (label + '-progress.json'))})

def widget(app, kind, label):
    return next(x for x in getattr(app, kind) if x.label == label)

try:
    command('batch-reference', ['sbt','-batch',
        'Test / runMain LivePipelineReference dataset/campaign_events.jsonl '+str(folder/'reference')])
    reference = {(r['campaign'], r['window_start_seconds']): r
                 for p in (folder/'reference').glob('part-*.json')
                 for line in p.read_text().splitlines() if (r := json.loads(line))}
    for label, start, end in [('first',0,len(raw)//2), ('second',len(raw)//2,len(raw))]:
        path = folder / (label + '.jsonl')
        path.write_text('\n'.join(raw[start:end])+'\n')
        command(label+'-produce', ['sbt','-batch','runMain KafkaEventProducer '+str(path)])
        consume(label+'-consume')
        windows, alerts = check(events[:end])
        if label=='second':
            for row in db.streaming_metrics.find({'dataset_id':namespace}):
                expected = reference[(row['campaign'], row['window_start_seconds'])]
                assert row['unique_impression_users'] == expected['unique_impression_users']
                assert row['ctr'] == expected['ctr']
                assert row['observed_cvr_proxy'] == expected['conversion_rate']
        report['stages'].append({'name':label, 'events':end, 'windows':windows, 'alerts':alerts})
        print(f'PASS {label}: {end} real Kafka events, {windows} windows, {alerts} alert evaluations', flush=True)
        os.environ.update(MONGO_URI=uri, MONGO_DATABASE=database)
        if label=='first':
            app = AppTest.from_file(str(ROOT/'dashboard/app.py')).run(timeout=45)
            widget(app,'radio','Data source').set_value('MongoDB').run(timeout=45)
            widget(app,'radio','Analysis mode').set_value('Streaming').run(timeout=45)
        else:
            widget(app,'button','Refresh now').click().run(timeout=45)
        assert not app.exception
        c = collections.Counter(e['event_type'] for e in events[:end])
        assert [m.value for m in app.metric[:3]] == [f'{c[t]:,}' for t in ('impression','click','conversion')]
    before = fingerprint()
    consume('restart-no-new-events')
    assert fingerprint() == before, 'Restart changed stored results'
    command('wrong-checkpoint', ['sbt','-batch','runMain CampaignIQStreaming kafka'],
            extra={'STREAM_CHECKPOINT_PATH':str(folder/'different-checkpoint')}, success=False)
    assert 'Dataset namespace belongs to another' in (folder/'wrong-checkpoint.log').read_text()
    assert fingerprint() == before, 'Mismatched checkpoint modified results'
    late = folder/'late.jsonl'
    late.write_text(raw[0]+'\n')
    command('late-produce', ['sbt','-batch','runMain KafkaEventProducer '+str(late)])
    consume('late-consume')
    assert fingerprint() == before, 'Expired late event changed results'
    progress = json.loads((folder/'late-consume-progress.json').read_text())
    dropped = sum(o.get('numRowsDroppedByWatermark',0) for p in progress for o in p.get('stateOperators',[]))
    assert dropped > 0, 'No recorded watermark rejection'
    selected = events[0]['campaign']
    widget(app,'multiselect','Campaigns').set_value([selected]).run(timeout=45)
    expected = collections.Counter(e['event_type'] for e in events if e['campaign']==selected)
    assert [m.value for m in app.metric[:3]] == [f'{expected[t]:,}' for t in ('impression','click','conversion')]
    widget(app,'multiselect','Campaigns').set_value([]).run(timeout=45)
    widget(app,'radio','Workspace').set_value('Alerts').run(timeout=45)
    assert not app.exception
    active = db.alerts.count_documents({'dataset_id':namespace,'active':True})
    assert app.metric[0].value == str(active)
    assert fingerprint() == before, 'Dashboard wrote to stored analytics'
    report.update(status='passed', restart_unchanged=True, late_rows_dropped=dropped,
                  dashboard_refresh=True, dashboard_campaign_filter=True,
                  dashboard_read_only=True, active_alert_evaluations=active)
    print('PASS checkpoint restart, late-event rejection, live dashboard refresh and read-only alerts',flush=True)
finally:
    (folder/'report.json').write_text(json.dumps(report,indent=2)+'\n')
    print('REPORT '+str(folder/'report.json'),flush=True)
    client.close()
