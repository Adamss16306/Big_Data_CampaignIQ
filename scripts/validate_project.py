"""C10 reproducible real-data suite. All database writes use fresh dedicated test databases."""
import argparse
from datetime import datetime, timezone
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def source_digest():
    files = sorted({*ROOT.glob('src/**/*.scala'), *ROOT.glob('dashboard/*.py'), *ROOT.glob('scripts/*.py'),
                    ROOT / 'build.sbt', ROOT / 'project/build.properties', ROOT / 'dashboard/requirements.lock.txt',
                    ROOT / '.streamlit/config.toml'})
    manifest = {str(path.relative_to(ROOT)): sha(path) for path in files}
    return hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest(), manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--sbt-cache', type=Path, help='Optional task-local sbt/Coursier cache directory')
    parser.add_argument('--report', type=Path, help='JSON report destination; defaults to the ignored run folder')
    options = parser.parse_args()
    if sys.flags.optimize:
        raise SystemExit('Run without -O so Python regression assertions are enabled.')
    if os.environ.get('TEST_MONGO') != 'true':
        raise SystemExit('Set TEST_MONGO=true; provide MONGO_URI for the local test server.')
    sbt = shutil.which('sbt')
    if not sbt:
        raise SystemExit('sbt is required on PATH.')
    os.chdir(ROOT)
    run_id = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '-' + uuid.uuid4().hex[:8]
    folder = ROOT / 'analytics-output/c10' / run_id
    folder.mkdir(parents=True)
    destination = options.report.resolve() if options.report else folder / 'report.json'
    env = os.environ.copy()
    for key in list(env):
        if key.startswith('ALERT_') or key in ('ANALYTICS_OUTPUT', 'PYTHONOPTIMIZE'):
            env.pop(key)
    env.update(TEST_MONGO='true', SPARK_MASTER='local[2]', SPARK_SHUFFLE_PARTITIONS='4')
    prefix = 'campaigniq_c10_test_' + uuid.uuid4().hex[:10]
    databases = {name: prefix + '_' + name for name in ('batch', 'stream', 'alerts', 'dashboard')}
    sbt_command = [sbt]
    if options.sbt_cache:
        cache = options.sbt_cache.resolve()
        env['COURSIER_CACHE'] = str(cache / 'coursier')
        sbt_command += ['-Dsbt.boot.directory=' + str(cache / 'boot'), '-Dsbt.global.base=' + str(cache / 'global'),
                        '-Dsbt.ivy.home=' + str(cache / 'ivy')]
    sbt_command += ['-batch']
    fingerprint, manifest = source_digest()
    report = dict(status='running', run_id=run_id, started_utc=datetime.now(timezone.utc).isoformat(),
        base_revision=subprocess.check_output(['git','rev-parse','HEAD'], text=True).strip(),
        source_sha256=fingerprint, source_files=manifest, test_databases=databases,
        input_sha256={name: sha(ROOT / name) for name in ('dataset/campaign_events.jsonl', 'dataset/criteo_sample.tsv')},
        versions={name: importlib.metadata.version(name) for name in ('streamlit','pandas','altair','pymongo','pyarrow')},
        python=sys.version.split()[0], stages=[], limitations=[
            'Real file-source Structured Streaming is tested; a live Kafka broker and advertising platform are not exercised.',
            'No full-scale performance claim, business attribution guarantee, or whole-batch MongoDB transaction is established.',
            'Browser rendering was checked for C09; C10 checks chart payloads and interactions through native AppTest.'])
    from pymongo import MongoClient
    with MongoClient(env.get('MONGO_URI','mongodb://localhost:27018'), serverSelectionTimeoutMS=3000) as client:
        report['versions']['mongodb'] = client.server_info()['version']
    def save():
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(json.dumps(report, indent=2) + '\n')
    def stage(name, command, database=None, extra=None):
        print('RUN ' + name, flush=True)
        stage_env = {**env, **(extra or {})}
        if database:
            stage_env['MONGO_DATABASE'] = database
        start = time.monotonic()
        log = folder / (name + '.log')
        with log.open('w') as stream:
            try:
                result = subprocess.run(command, env=stage_env, stdout=stream, stderr=subprocess.STDOUT,
                                        cwd=ROOT, timeout=600)
                code = result.returncode
            except subprocess.TimeoutExpired:
                code = 124
        output = log.read_text(errors='replace')
        passed = [line.removeprefix('[info] ') for line in output.splitlines() if line.startswith(('PASS ', '[info] PASS '))]
        report['stages'].append(dict(name=name, exit_code=code, elapsed_seconds=round(time.monotonic()-start,3), checks=passed))
        save()
        if code:
            print(output[-6000:], file=sys.stderr)
            raise RuntimeError(f'{name} failed (exit {code}); inspect {log.relative_to(ROOT)}')
        print('PASS ' + name, flush=True)
        return output
    python = sys.executable
    try:
        stage('build_and_real_exports', sbt_command + ['compile', 'Test / compile', 'runMain HistoricalAnalysis dataset/campaign_events.jsonl',
                                                       'runMain DistinctBenchmark dataset/campaign_events.jsonl', 'runMain GenerateAlerts dataset/campaign_events.jsonl'])
        report['analytics'] = json.loads(stage('analytics_oracle', [python,'scripts/validate_analytics.py','--events','dataset/campaign_events.jsonl','--sample','dataset/criteo_sample.tsv']))
        report['alerts'] = json.loads(stage('alert_oracle', [python,'scripts/validate_alerts.py','--events','dataset/campaign_events.jsonl']))
        stage('mongodb_batch_documents', sbt_command + ['Test / runMain MongoBatchChecks'], databases['batch'])
        stage('streaming_retries_and_checkpoint', sbt_command + ['Test / runMain SparkMongoSinkChecks'], databases['stream'])
        stage('alert_lifecycle_and_streaming', sbt_command + ['Test / runMain AlertChecks'], databases['alerts'])
        stage('dashboard_exports', [python,'scripts/test_dashboard.py'])
        stage('chart_payloads', [python,'scripts/validate_dashboard_charts.py'])
        stage('dashboard_mongodb', [python,'scripts/test_dashboard_mongo.py'], databases['dashboard'],
              {'C09_STREAM_FIXTURE_DATABASE':databases['alerts']})
        report['benchmark_trials'] = [json.loads(line) for part in (ROOT / 'analytics-output/benchmark_trials').glob('part-*.json')
                                      for line in part.read_text().splitlines() if line]
        report['status'] = 'passed'
        print(f'PASS C10: all {len(report["stages"])} stages passed; report: {destination}', flush=True)
    except Exception as error:
        report['status'] = 'failed'
        report['failure'] = str(error)
        raise
    finally:
        report['finished_utc'] = datetime.now(timezone.utc).isoformat()
        save()


if __name__ == '__main__':
    main()
