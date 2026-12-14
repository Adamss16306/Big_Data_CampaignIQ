"""Independent rule oracle using only the shared real events and Python standard library."""
import argparse
import collections
import json
import hashlib
from pathlib import Path

parser = argparse.ArgumentParser()
parser.add_argument('--events', type=Path, default=Path('dataset/campaign_events_demo.jsonl'))
parser.add_argument('--output', type=Path, default=Path('analytics-output'))
options = parser.parse_args()
events = [json.loads(line) for line in options.events.read_text().splitlines()]
by_campaign = collections.defaultdict(list)
for event in events:
    by_campaign[event['campaign']].append(event)
cutoff = max(e['event_time_seconds'] for e in events)
alerts = [json.loads(line) for part in (options.output / 'alerts').glob('part-*.json') for line in part.read_text().splitlines()]
assert len(alerts) == len(by_campaign) * 3
assert len({(r['campaign'], r['rule']) for r in alerts}) == len(alerts)
dataset = hashlib.sha256(options.events.read_bytes()).hexdigest()
assert {r['campaign'] for r in alerts} == set(by_campaign)
assert all(r['dataset_id'] == dataset and r['source'] == 'historical' for r in alerts)
for row in alerts:
    records = by_campaign[row['campaign']]
    counts = collections.Counter(e['event_type'] for e in records)
    impressions, clicks, conversions = (counts[k] for k in ('impression','click','conversion'))
    assert (row['impressions'], row['clicks'], row['conversions']) == (impressions, clicks, conversions)
    assert row['explanation'].strip()
    last = max((e['event_time_seconds'] for e in records if e['event_type'] == 'impression'), default=None)
    mature = last is not None and cutoff - last >= row['conversion_grace_seconds']
    if row['rule'] == 'low_ctr':
        eligible, ready, value = impressions >= row['minimum_count'], True, clicks/impressions if impressions else None
        triggered = value is not None and value < row['threshold']
    elif row['rule'] == 'low_observed_cvr':
        eligible, ready, value = clicks >= row['minimum_count'], mature, conversions/clicks if clicks else None
        triggered = value is not None and value < row['threshold']
    else:
        assert row['rule'] == 'clicks_without_conversions'
        eligible, ready, value = clicks >= row['minimum_count'], mature, conversions
        triggered = conversions == 0
    status = 'insufficient_data' if not eligible else 'pending' if not ready else 'active' if triggered else 'clear'
    assert row['status'] == status and row['active'] == (status == 'active'), row
    assert row['observed_value'] == value and row['conversion_mature'] == mature
    assert row['observed_through_seconds'] == cutoff
print(json.dumps(dict(status='PASS', campaigns=len(by_campaign), evaluations=len(alerts),
    active_rules=dict(collections.Counter(r['rule'] for r in alerts if r['active'])),
    checks='Every exported alert state, count eligibility, delay readiness, threshold value and active flag matches the independent real-event oracle'), indent=2))
