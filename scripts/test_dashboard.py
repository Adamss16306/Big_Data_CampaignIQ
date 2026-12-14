"""C09 regression checks against actual C01–C08 exports; no fabricated campaign fixtures."""
import json
import math
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)
sys.path.insert(0, str(ROOT / 'dashboard'))
from streamlit.testing.v1 import AppTest
from data import Repository, DataError, aggregate_windows, select_windows, totals, trend, csv_bytes, validate_frame


def widget(app, kind, label):
    return next(item for item in getattr(app, kind) if item.label == label)


def clean(app):
    assert not app.exception, app.exception
    assert not app.error, [e.value for e in app.error]


def run_export_checks():
    repo = Repository()
    history, windows = repo.read('historical_metrics'), repo.read('window_metrics')
    assert len(history) == 637 and len(windows) == 10414
    dataset = history.dataset_id.iloc[0]
    grouped = aggregate_windows(windows)
    assert totals(grouped) == totals(history)
    assert 'unique_impression_users' not in grouped
    assert totals(history)['ctr'] == 3615 / 10000
    selected = select_windows(windows, ['30801593'], (0, 300000))
    assert selected.campaign.eq('30801593').all()
    assert selected.window_start_seconds.ge(0).all() and selected.window_end_seconds.le(300000).all()
    assert totals(aggregate_windows(selected))['impressions'] == int(selected.impressions.sum())
    daily = trend(windows, 86400)
    assert daily.impressions.sum() == 10000 and daily.clicks.sum() == 3615
    assert repo.read('historical_metrics', 'missing').empty
    assert repo.read('alerts', dataset, 'streaming').empty
    assert csv_bytes(history[['campaign']]).startswith(b'\xef\xbb\xbf')
    try:
        validate_frame('historical_metrics', history.head(1).to_dict('records') * 2)
        raise AssertionError('Accepted duplicate historical identities')
    except DataError:
        pass
    try:
        Repository(max_rows=100).read('window_metrics')
        raise AssertionError('Silently truncated results')
    except DataError:
        pass
    with TemporaryDirectory() as temporary:
        assert Repository(root=temporary).read('historical_metrics').empty
        folder = Path(temporary) / 'historical_metrics'
        folder.mkdir()
        try:
            Repository(root=temporary).read('historical_metrics')
            raise AssertionError('Accepted incomplete export')
        except DataError:
            pass
    print('PASS real-data calculations, dataset/source isolation, complete-window filtering, non-additive audiences, duplicate and row-limit guards')

    app = AppTest.from_file(str(ROOT / 'dashboard/app.py')).run(timeout=45)
    clean(app)
    assert [m.value for m in app.metric[:3]] == ['10,000', '3,615', '517']
    widget(app, 'multiselect', 'Campaigns').select('30801593').run(timeout=45)
    clean(app)
    assert app.metric[0].value == '261'
    widget(app, 'toggle', 'Use full event-time range').set_value(False).run(timeout=45)
    clean(app)
    widget(app, 'slider', 'Relative event-time range (seconds; end exclusive)').set_value((0, 300000)).run(timeout=45)
    clean(app)
    assert app.metric[0].value == f"{int(selected.impressions.sum()):,}"
    widget(app, 'radio', 'Workspace').set_value('Campaign details').run(timeout=45)
    clean(app)
    widget(app, 'selectbox', 'Campaign to inspect').set_value('30801593').run(timeout=45)
    clean(app)
    assert any(m.label == 'Unique impression users' and m.value == '261' for m in app.metric)
    widget(app, 'radio', 'Workspace').set_value('Compare campaigns').run(timeout=45)
    clean(app)
    first = widget(app, 'selectbox', 'First campaign')
    second = widget(app, 'selectbox', 'Second campaign')
    assert first.value != second.value
    widget(app, 'selectbox', 'First campaign').set_value('15398570').run(timeout=45)
    clean(app)
    assert widget(app, 'selectbox', 'First campaign').value != widget(app, 'selectbox', 'Second campaign').value
    widget(app, 'radio', 'Workspace').set_value('Alerts').run(timeout=45)
    clean(app)
    assert app.metric[0].value == '42' and app.metric[1].value != '42'
    widget(app, 'multiselect', 'Alert states').set_value(['clear']).run(timeout=45)
    clean(app)
    widget(app, 'radio', 'Workspace').set_value('Benchmarks').run(timeout=45)
    clean(app)
    trial_frame = repo.read('benchmark_trials')
    selected_run = widget(app, 'selectbox', 'Benchmark run').value
    medians = trial_frame[trial_frame.run_id.eq(selected_run)].groupby('algorithm').elapsed_ms.median()
    assert app.metric[0].value == f"{medians['exact']:.2f} ms" and app.metric[1].value == f"{medians['hll']:.2f} ms"
    widget(app, 'multiselect', 'Benchmark campaigns').select('30801593').run(timeout=45)
    clean(app)
    assert any(len(frame.value) == 1 for frame in app.dataframe)
    widget(app, 'radio', 'Workspace').set_value('Overview').run(timeout=45)
    widget(app, 'radio', 'Analysis mode').set_value('Streaming').run(timeout=45)
    clean(app)
    assert any('Choose MongoDB' in item.value for item in app.info)
    with TemporaryDirectory() as temporary:
        os.environ['ANALYTICS_OUTPUT'] = temporary
        empty = AppTest.from_file(str(ROOT / 'dashboard/app.py')).run(timeout=45)
        clean(empty)
        assert any('No results' in item.value for item in empty.info)
    os.environ.pop('ANALYTICS_OUTPUT', None)
    print('PASS real dashboard KPIs, campaign/time filters, details, comparisons, alert states, benchmark run/campaign filters and honest empty/streaming states')


if __name__ == '__main__':
    run_export_checks()
