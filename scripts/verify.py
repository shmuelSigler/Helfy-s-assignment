#!/usr/bin/env python3
"""Run against a running Compose stack. Requires Python 3 and Docker Compose."""
import base64
import json
import subprocess
import time
import urllib.parse
import urllib.request
import uuid

CONNECT = 'http://localhost:8083'
METRICS = 'http://localhost:65530/metrics'
PROMETHEUS = 'http://localhost:9090'
ELASTICSEARCH = 'http://localhost:9200'
GRAFANA = 'http://localhost:3000'
AUTH = 'Basic ' + base64.b64encode(b'admin:cdc-demo').decode()
OPERATIONS = {'c': 'insert', 'u': 'update', 'd': 'delete'}


def http(url, payload=None, auth=False):
    headers = {'Content-Type': 'application/json'}
    if auth:
        headers['Authorization'] = AUTH
    data = json.dumps(payload).encode() if payload is not None else None
    with urllib.request.urlopen(urllib.request.Request(url, data, headers), timeout=15) as response:
        return json.load(response)


def wait_for(description, check, timeout=180):
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            result = check()
            if result:
                print(f'OK: {description}', flush=True)
                return result
        except (OSError, ValueError, KeyError) as error:
            last_error = error
        time.sleep(2)
    raise RuntimeError(f'Timed out waiting for {description}: {last_error}')


def connector_ready():
    status = http(f'{CONNECT}/connectors/shop-cdc/status')
    return (status['connector']['state'] == 'RUNNING'
            and len(status['tasks']) == 1
            and status['tasks'][0]['state'] == 'RUNNING')


def counters():
    with urllib.request.urlopen(METRICS, timeout=10) as response:
        lines = response.read().decode().splitlines()
    result = {}
    for line in lines:
        if line.startswith('cdc_events_total{'):
            labels, value = line.split('} ', 1)
            pairs = dict(item.split('=', 1) for item in labels.split('{', 1)[1].split(','))
            result[(pairs['table'].strip('"'), pairs['operation'].strip('"'))] = float(value)
    return result


def prom_query(query):
    encoded = urllib.parse.urlencode({'query': query})
    return http(f'{PROMETHEUS}/api/v1/query?{encoded}')['data']['result']


def compose(*args, input_data=None, check=True):
    return subprocess.run(['docker', 'compose', *args], input=input_data, text=True,
                          capture_output=True, check=check, timeout=60)


def run_sql(sql):
    return compose('exec', '-T', '-e', 'MYSQL_PWD=app', 'mysql', 'mysql',
                   '-uapp', '-N', '-B', 'shop', input_data=sql).stdout


def kafka_records(table):
    result = compose('exec', '-T', 'kafka', '/opt/kafka/bin/kafka-console-consumer.sh',
                     '--bootstrap-server', 'kafka:9092', '--topic', f'cdc.shop.{table}',
                     '--from-beginning', '--timeout-ms', '5000', check=False)
    return [json.loads(line) for line in result.stdout.splitlines() if line.strip()]


def operations_for(records, row_id):
    found = set()
    for event in records:
        if not event or event.get('op') not in OPERATIONS:
            continue
        row = event.get('after') or event.get('before')
        if row and row['id'] == row_id:
            found.add(OPERATIONS[event['op']])
    return found


def elastic_records():
    response = http(f'{ELASTICSEARCH}/cdc-*/_search', {
        'size': 500,
        'sort': [{'@timestamp': 'desc'}],
        'query': {'term': {'type.keyword': 'cdc'}}
    })
    events = {'customers': [], 'orders': []}
    for hit in response['hits']['hits']:
        source = hit['_source']
        events[source['table']].append(json.loads(source['message']))
    return events


def grafana_query(target):
    now = int(time.time() * 1000)
    query = {**target, 'intervalMs': 5000, 'maxDataPoints': 1000}
    return http(f'{GRAFANA}/api/ds/query', {
        'from': str(now - 3600000), 'to': str(now), 'queries': [query]
    }, auth=True)['results'][target['refId']]


def verify():
    wait_for('connector and task running', connector_ready)
    wait_for('six Prometheus counter series', lambda: len(counters()) == 6)
    wait_for('Prometheus has at least two baseline scrapes',
             lambda: (values := prom_query('min(count_over_time(cdc_events_total[1m]))')) and float(values[0]['value'][1]) >= 2)
    baseline = counters()

    email = f'verify-{uuid.uuid4().hex}@example.com'
    ids = run_sql(f"""
INSERT INTO customers (name, email) VALUES ('Verification', '{email}');
SET @customer = LAST_INSERT_ID();
SELECT @customer;
INSERT INTO orders (customer_id, amount) VALUES (@customer, 12.34);
SET @order = LAST_INSERT_ID();
SELECT @order;
UPDATE customers SET name = 'Verified' WHERE id = @customer;
UPDATE orders SET status = 'paid' WHERE id = @order;
DELETE FROM orders WHERE id = @order;
DELETE FROM customers WHERE id = @customer;
""")
    customer_id, order_id = map(int, ids.split())
    rows = {'customers': customer_id, 'orders': order_id}
    expected = set(OPERATIONS.values())

    for table, row_id in rows.items():
        assert operations_for(kafka_records(table), row_id) == expected, f'Missing Kafka events for {table}'
        print(f'OK: Kafka has insert, update and delete for {table}', flush=True)

    def check_counters():
        current = counters()
        return all(current.get(labels, 0) == value + 1 for labels, value in baseline.items())

    wait_for('consumer counted all six changes', check_counters)

    def check_logs():
        logs = elastic_records()
        return all(operations_for(logs[table], row_id) == expected for table, row_id in rows.items())

    wait_for('Elasticsearch has the six raw CDC events', check_logs)
    dashboard = wait_for('Grafana dashboard provisioned', lambda: http(
        f'{GRAFANA}/api/dashboards/uid/cdc-overview', auth=True)['dashboard'])
    panels = {panel['type']: panel for panel in dashboard['panels']}
    logs_target = panels['logs']['targets'][0]
    pie_target = panels['piechart']['targets'][0]
    assert logs_target['datasource']['uid'] == 'elasticsearch'
    assert pie_target['datasource']['uid'] == 'prometheus' and pie_target['instant']

    def check_pie():
        values = prom_query(pie_target['expr'])
        return {series['metric']['operation'] for series in values if float(series['value'][1]) > 0} == expected

    wait_for('dashboard pie expression has all three operations', check_pie)
    for target in (logs_target, pie_target):
        result = grafana_query(target)
        assert result.get('status', 200) == 200 and not result.get('error'), result
        assert any(frame.get('data', {}).get('values') and any(frame['data']['values'])
                   for frame in result.get('frames', [])), f'No Grafana data from {target["datasource"]["uid"]}'
        print(f'OK: Grafana query returned data from {target["datasource"]["uid"]}', flush=True)
    print('End-to-end verification passed.')


if __name__ == '__main__':
    verify()
