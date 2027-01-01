"""Opt-in one-hour local observation; keeps raw evidence and restores the API."""
import argparse
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone

import psycopg
from psycopg.rows import dict_row
import requests

from verify_operational_alerts import local_session

ROOT = Path(__file__).resolve().parents[1]
DURATION = 3600


def stamp():
    return datetime.now(timezone.utc).isoformat()


def write_json(path, data):
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps(data, default=str, indent=2) + '\n')
    temporary.replace(path)


def database_snapshot(started):
    with psycopg.connect(host=os.getenv('PGHOST', '127.0.0.1'),
                        port=int(os.getenv('POSTGRES_PORT', '15432')),
                        dbname=os.getenv('POSTGRES_DB', 'energy'),
                        user=os.getenv('ENERGY_READER_USER', 'energy_reader'),
                        password=os.getenv('ENERGY_READER_PASSWORD', 'energy_reader_local'),
                        connect_timeout=5, row_factory=dict_row,
                        options='-c statement_timeout=10000') as conn:
        conn.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
        demand = conn.execute('''SELECT count(*) AS rows,
            count(*)-count(DISTINCT (dataset_id,event_time_utc)) AS duplicates,
            max(event_time_utc) AS latest_event, max(ingested_at_utc) AS latest_ingestion
            FROM fact_demand''').fetchone()
        cycles = conn.execute('''SELECT run_id,status,started_at_utc,ended_at_utc,row_count,error_type
            FROM pipeline_runs WHERE pipeline='forecast_cycle' AND started_at_utc >= %s
            ORDER BY started_at_utc''', (started,)).fetchall()
        forecast = conn.execute('''SELECT model_version,forecast_origin_utc,published_slots,
            expected_slots,request_id FROM forecast_runs ORDER BY forecast_origin_utc DESC LIMIT 1''').fetchone()
        scores = conn.execute('SELECT count(*) AS scored_slots,max(evaluated_at_utc) AS latest_evaluation FROM forecast_evaluations').fetchone()
        duplicates = conn.execute('''SELECT count(*)-count(DISTINCT
            (model_version,forecast_origin_utc,target_time_utc)) AS duplicates FROM fact_forecast''').fetchone()
    return dict(demand=demand, cycles=cycles, forecast=forecast, scores=scores,
                forecast_duplicates=duplicates['duplicates'])


def sample(started, base, session):
    result = {'at_utc': stamp(), 'errors': [], 'http': {}}
    for name, url in {'api': 'http://127.0.0.1:18081/ready',
                      'dashboard': 'http://127.0.0.1:18502/healthz'}.items():
        try:
            response = requests.get(url, timeout=5)
            result['http'][name] = response.status_code
        except requests.RequestException:
            result['http'][name] = None
    try:
        result['database'] = database_snapshot(started)
    except psycopg.Error as exc:
        result['errors'].append('database:' + type(exc).__name__)
    try:
        response = session.get(base + '/api/prometheus/grafana/api/v1/rules', timeout=10)
        response.raise_for_status()
        result['alerts'] = [{'name': rule['name'], 'state': rule.get('state'), 'health': rule.get('health')}
                            for group in response.json()['data']['groups'] for rule in group['rules']
                            if rule.get('labels', {}).get('project') == 'energy']
    except (requests.RequestException, KeyError, ValueError) as exc:
        result['errors'].append('grafana:' + type(exc).__name__)
    return result


def assess(samples, elapsed, outage_ok):
    databases = [s['database'] for s in samples if 'database' in s]
    cycles = {c['run_id']: c for d in databases for c in d['cycles']}
    scheduled = [c for c in cycles.values() if c['run_id'].startswith('forecast-cycle:scheduled__')]
    gaps = [(datetime.fromisoformat(b['at_utc']) - datetime.fromisoformat(a['at_utc'])).total_seconds()
            for a, b in zip(samples, samples[1:])]
    checks = {
        'one_hour_observed': elapsed >= DURATION and len(samples) >= 60 and max(gaps, default=999) <= 90,
        'two_scheduled_starts': len(scheduled) >= 2,
        'scheduled_cycle_completed': any(c['status'] == 'success' for c in scheduled),
        'no_failed_cycles': bool(scheduled) and all(c['status'] != 'failed' for c in scheduled),
        'no_duplicate_keys': len(databases) == len(samples) and all(
            d['demand']['duplicates'] == 0 and d['forecast_duplicates'] == 0 for d in databases),
        'new_ingestion': len(databases) >= 2 and databases[-1]['demand']['latest_ingestion'] != databases[0]['demand']['latest_ingestion'],
        'new_forecast': len(databases) >= 2 and databases[-1]['forecast'] is not None and
            databases[-1]['forecast'] != databases[0]['forecast'],
        'no_sampling_errors': all(not s['errors'] for s in samples),
        'alert_queries_healthy': all(len(s.get('alerts', [])) == 5 and all(
            a['health'] == 'ok' for a in s.get('alerts', [])) for s in samples),
        'dashboard_available': all(s['http']['dashboard'] == 200 for s in samples),
        'api_restored': samples[-1]['http']['api'] == 200,
        'controlled_outage_recovered': outage_ok,
    }
    return {'status': 'verified' if all(checks.values()) else 'needs_review',
            'checks': checks, 'scheduled_cycles': list(cycles.values()),
            'samples': len(samples), 'elapsed_seconds': elapsed,
            'max_sample_gap_seconds': max(gaps, default=None)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-dir', type=Path, required=True)
    parser.add_argument('--with-api-outage', action='store_true')
    args = parser.parse_args()
    folder = args.output_dir.resolve()
    folder.mkdir(parents=True, exist_ok=True)
    # Never overwrite evidence from an earlier invocation.
    with (folder / 'started.json').open('x') as output:
        json.dump({'at_utc': stamp(), 'duration_seconds': DURATION}, output)
    for line in (ROOT / '.env').read_text().splitlines():
        if line and not line.startswith('#') and '=' in line:
            key, value = line.split('=', 1)
            os.environ.setdefault(key, value)
    base, session = local_session()
    started, clock_start = stamp(), time.monotonic()
    samples, outage, outage_log = [], None, None
    interrupted = False
    failure = None
    def stop(*_):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, stop)
    try:
        while True:
            current = sample(started, base, session)
            samples.append(current)
            with (folder / 'samples.jsonl').open('a') as output:
                output.write(json.dumps(current, default=str) + '\n')
            elapsed = time.monotonic() - clock_start
            write_json(folder / 'progress.json', {'status': 'running', 'started_at_utc': started,
                       'elapsed_seconds': elapsed, 'samples': len(samples), 'latest': current})
            print(json.dumps({'at_utc': current['at_utc'], 'elapsed_seconds': round(elapsed),
                              'samples': len(samples), 'errors': current['errors']}), flush=True)
            if args.with_api_outage and outage is None and elapsed >= 600:
                outage_log = (folder / 'outage.log').open('w')
                outage = subprocess.Popen([sys.executable, str(ROOT / 'scripts/test_service_alert.py'),
                                           '--output-dir', str(folder)], cwd=ROOT,
                                          stdout=outage_log, stderr=subprocess.STDOUT)
            if elapsed >= DURATION:
                break
            time.sleep(min(60, DURATION - elapsed))
    except KeyboardInterrupt:
        interrupted = True
    except Exception as exc:
        failure = type(exc).__name__
        raise
    finally:
        if outage is not None and outage.poll() is None:
            # Give the child's finally block time to restore the API.
            outage.wait(timeout=660)
        if outage_log:
            outage_log.close()
        if args.with_api_outage:
            subprocess.run(['docker', 'compose', '--profile', 'core', '--profile', 'dashboard',
                            'up', '-d', '--wait', 'api'], cwd=ROOT, check=True, timeout=120)
        samples.append(sample(started, base, session))
        with (folder / 'samples.jsonl').open('a') as output:
            output.write(json.dumps(samples[-1], default=str) + '\n')
        result = assess(samples, time.monotonic() - clock_start, outage is not None and outage.returncode == 0)
        if interrupted:
            result['status'] = 'interrupted'
        if failure:
            result.update(status='failed', error_type=failure)
        result.update(started_at_utc=started, ended_at_utc=stamp())
        write_json(folder / 'result.json', result)
        write_json(folder / 'progress.json', result)
        lines = ['# Validation fonctionnelle locale — une heure', '',
                 'État : **' + result['status'] + '**.', '',
                 'Début UTC : ' + started + '. Fin UTC : ' + result['ended_at_utc'] + '.', '',
                 '| Contrôle | Résultat |', '| --- | --- |']
        lines += ['| ' + name + ' | ' + ('Validé' if ok else 'À examiner') + ' |'
                  for name, ok in result['checks'].items()]
        lines += ['', 'Les alertes de fraîcheur et de couverture sont conservées. Une heure ne constitue pas une validation de performance ML durable.',
                  'Les scores prospectifs dépendent des mesures effectivement publiées et ingérées ; aucun score supplémentaire n’est exigé artificiellement.',
                  'Le cycle commencé en fin de fenêtre peut être encore en cours. Le test ne lance pas NiFi ou Spark Streaming et ne valide pas leur fonctionnement continu.']
        (folder / 'REPORT.md').write_text('\n'.join(lines) + '\n')
    return 0 if result['status'] == 'verified' else 1


if __name__ == '__main__':
    raise SystemExit(main())
