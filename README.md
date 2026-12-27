# MySQL CDC platform

A small order database streams row changes through Debezium and Kafka to a Node.js consumer. Elasticsearch stores the raw change events and Prometheus records processing counters. Both are available in Grafana.

## Run locally

Requirements: Docker Engine with Docker Compose v2 (or Docker Desktop), free ports 3000, 8083, 9090, 9200 and 65530. Allow at least 6 GB of memory and 10 GB of free disk space for Docker.

From the repository root:

```bash
docker-compose up
```

`docker compose up` is equivalent with the Compose plugin. Add `-d` to run in the background. The first start downloads images, initializes the database, registers the connector and provisions Grafana. It can take a few minutes.

| Service | Address |
| --- | --- |
| Grafana | http://localhost:3000 (admin / cdc-demo) |
| Kafka Connect | http://localhost:8083 |
| Elasticsearch | http://localhost:9200 |
| Prometheus | http://localhost:9090 |
| Consumer metrics | http://localhost:65530/metrics |

Kafka and MySQL are available on the Compose network. The `register-connector` service exiting with code 0 is expected; the remaining services keep running.

## Architecture

```mermaid
flowchart LR
    DB[(MySQL)] -->|Row binlog| Connect[Debezium / Kafka Connect]
    Connect -->|CDC events| Kafka[Kafka]
    Kafka --> Consumer[Node.js consumer]
    Consumer -->|JSON logs| LogFile[(Shared log volume)]
    LogFile --> FluentBit[Fluent Bit]
    FluentBit --> Elasticsearch[(Elasticsearch)]
    Consumer -->|/metrics| Prometheus[Prometheus]
    Elasticsearch --> Grafana[Grafana]
    Prometheus --> Grafana
```

- MySQL 8 uses row-based binary logging with full row images. `customers` and `orders` have primary keys; orders reference customers. Ordered init scripts create the schema, a dedicated replication user and four seed rows. The application user is created by the MySQL image.
- Kafka runs as one combined broker/controller in KRaft mode, avoiding ZooKeeper for this local stack. Each CDC table has a topic (`cdc.shop.customers`, `cdc.shop.orders`) with one partition.
- Kafka Connect runs the MySQL connector and stores schema history and offsets in Kafka. A one-shot service uses the Connect REST API to upsert the named connector and waits for its task to be running. Health-based dependencies prevent registration against an unready worker or database.
- Debezium first snapshots existing rows, then tails the binlog. The consumer retains the raw event envelope, including `before`, `after`, operation and source metadata, as the message field in each JSON log. Snapshot reads (`r`) are logged but excluded from counters. Null tombstones are ignored because the preceding delete event already represents the change. Decimals are captured as strings to preserve precision.
- Fluent Bit tails the same JSON lines written to the consumer's console, using a shared named volume instead of host-specific Docker log paths. It persists its read position and buffers, and sends logs to daily `cdc-*` Elasticsearch indices. The single-node Elasticsearch instance uses free-space watermarks of 3 GB (low), 2 GB (high) and 1 GB (flood stage) so the demo can run on large, nearly full disks without disabling disk protection.
- Prometheus scrapes the consumer every five seconds. The counter `cdc_events_total{table,operation}` is initialized for both tables and all three change operations. Grafana's pie chart uses the instant query `sum by (operation) (increase(cdc_events_total[1h]))`, aggregating across tables and handling observed counter resets. Prometheus estimates the increase over a sampled interval, so results can be fractional; display values are rounded to whole events.

## Verify

Check the container and connector status:

```bash
docker compose ps -a
curl http://localhost:8083/connectors/shop-cdc/status
```

The connector and its single task should report `RUNNING`. Open Grafana's **CDC Overview** dashboard (http://localhost:3000/d/cdc-overview). The raw events panel should show the four initial snapshots; the change counters should remain at zero on a fresh start.

To generate changes manually, wait until Prometheus has scraped the zero counters twice (about ten seconds after the consumer starts), then connect to MySQL:

```bash
docker compose exec mysql mysql -uapp -p shop
```

Enter password `app` and execute:

```sql
INSERT INTO customers (name, email) VALUES ('Test customer', 'test@example.com');
UPDATE customers SET name = 'Updated customer' WHERE email = 'test@example.com';
DELETE FROM customers WHERE email = 'test@example.com';
```

Check the raw messages in Kafka, stopping the command after the events appear:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic cdc.shop.customers --from-beginning
```

Check `docker compose logs consumer`, the metrics endpoint and the Grafana dashboard. The three customer counters should each increase by one; the pie chart refreshes automatically as Prometheus scrapes the consumer.

For automated verification on an otherwise idle stack (requires Python 3.10+):

```bash
python scripts/verify.py
```

The script creates, modifies and deletes a temporary customer and order. It checks the connector, Kafka events, all six counter series, Elasticsearch documents, and data returned by the two Grafana panel queries. It does not leave test rows in the database.

To run the consumer unit tests locally with Node.js 22 or later:

```bash
cd consumer
npm ci
npm test
```

## Lifecycle and limitations

Use `docker compose down` to stop the platform while retaining its data. To repeat database initialization and the initial snapshot, use `docker compose down -v` before starting again. This deletes all project volumes, including database rows, Kafka offsets, metrics and logs.

The stack is for local development: one Kafka broker, no TLS or authentication between infrastructure services, fixed demo credentials, and unbounded demo log storage. External HTTP ports bind only to localhost. Real deployments should use managed secrets, network controls, retention policies, storage limits, and redundant infrastructure. Kafka delivery is at least once; a consumer crash may cause replayed events, and Prometheus counters represent processed deliveries, not an exactly-once audit ledger. Counts before the first scrape or after a crash but before a scrape cannot be recovered from Prometheus alone.

## Validation

Eight consumer unit tests passed. The Compose configuration and Prometheus configuration were validated.

The [Compose integration workflow](https://github.com/shmuelSigler/Helfy-s-assignment/actions/runs/52113441181) passed on an Ubuntu 24.04 GitHub-hosted runner. It built the consumer image and verified the stack in three scenarios:

- Clean startup: four initial snapshot records and six zero-valued counters, followed by insert, update and delete events on both tables.
- Restart with existing volumes: the connector resumed and the same end-to-end checks passed with new test rows.
- Clean redeployment after deleting all project volumes: the end-to-end checks passed again.

All three end-to-end runs verified Kafka records, consumer counters, Elasticsearch documents and Grafana panel data through the datasource query API. The Grafana checks validate the provisioned dashboard and queries, not visual rendering in a browser.
