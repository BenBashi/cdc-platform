# CDC Platform

A small end-to-end data platform. Every insert, update and delete in MySQL is captured with Debezium, streamed through Kafka and processed by a Node.js consumer. The events are then available as logs in Elasticsearch and as metrics in Prometheus, and both are shown in one Grafana dashboard.

## Architecture

```mermaid
flowchart LR
    MySQL[(MySQL 8.4)] -->|binlog| Connect[Kafka Connect<br/>Debezium]
    Init[connect-init] -.->|registers connector| Connect
    Connect --> Kafka[[Kafka]]
    Kafka --> Consumer[Node.js consumer]
    Consumer -->|JSON logs| Filebeat --> ES[(Elasticsearch)] --> Grafana
    Consumer -->|:65530/metrics| Prometheus --> Grafana
```

1. MySQL writes every row change to its binary log.
2. Debezium reads the binlog and publishes each change to a Kafka topic, one topic per table (for example `cdc.shop.orders`).
3. The consumer prints each event as one line of JSON and increases a counter, labelled by table and operation.
4. Filebeat ships the JSON lines to Elasticsearch. Prometheus scrapes the counter every 5 seconds.
5. Grafana shows the raw events (Elasticsearch) and a pie chart of the last hour's changes (Prometheus).

## Requirements

- Docker with Docker Compose v2
- At least 6 GB of memory available to Docker (recommended)
- Free ports: 3000, 8083, 9090, 9200, 65530

## Run

```bash
git clone https://github.com/BenBashi/cdc-platform.git
cd cdc-platform
docker compose up -d --build
```

No manual steps are needed. The first run takes a few minutes because of the image downloads.

Check the status:

```bash
docker compose ps -a
```

`connect-init` should show `Exited (0)`. It is a one-time job that registers the Debezium connector and then stops. All other services should be up.

## Try it

Make some changes in the database:

```bash
docker compose exec mysql mysql -uapp_user -papp_pass shop -e "
  INSERT INTO orders (customer_id, amount) VALUES (1, 10), (2, 20);
  UPDATE orders SET status='paid' WHERE id=1;
  DELETE FROM orders WHERE amount=20;"
```

Wait about 30 seconds, then open Grafana and go to **Dashboards > CDC Overview**.

| Service | URL | Login |
|---|---|---|
| Grafana | http://localhost:3000 | `admin` / `admin` |
| Prometheus | http://localhost:9090 | none |
| Consumer metrics | http://localhost:65530/metrics | none |
| Kafka Connect | http://localhost:8083/connectors | none |
| Elasticsearch | http://localhost:9200/cdc-events/_search?pretty | none |

## Check each stage

```bash
# Connector status: RUNNING should appear twice
curl http://localhost:8083/connectors/mysql-connector/status

# Raw events in Kafka
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic cdc.shop.orders --from-beginning --timeout-ms 10000

# Events printed by the consumer
docker compose logs consumer

# Events stored in Elasticsearch
curl "http://localhost:9200/cdc-events/_count?pretty"
```

## Project structure

```
.
├── docker-compose.yml           # All services
├── mysql/
│   ├── conf.d/cdc.cnf           # Binlog settings required by Debezium
│   └── initdb/                  # Schema, seed data and the Debezium user
├── connect/
│   └── mysql-connector.json     # Debezium connector configuration
├── consumer/                    # Node.js consumer and its Dockerfile
├── prometheus/prometheus.yml    # Scrape configuration
├── filebeat/filebeat.yml        # Log collection and parsing
└── grafana/
    ├── provisioning/            # Data sources and dashboard provider
    └── dashboards/              # The dashboard, as JSON
```

## Design decisions

- **Debezium reads the binlog instead of polling tables.** It also catches deletes and intermediate updates, and it does not add queries to the tables.
- **The connector is registered by a one-time container.** Kafka Connect in distributed mode accepts connectors only through its REST API. The job uses `PUT`, so running it again updates the connector instead of failing.
- **Kafka runs in KRaft mode with one broker.** ZooKeeper is not needed. One broker is enough locally, but it means there is no replication.
- **Snapshot rows have their own label.** Debezium first reads the rows that already exist. They are counted as `snapshot`, so they do not appear as inserts in the pie chart.
- **Counters start at 0.** Prometheus `increase()` would otherwise miss the first event of each type.
- **The consumer uses the `json-file` log driver explicitly.** Filebeat cannot read Docker's `local` log format, which is the default on some machines.
- **Services start in order.** Health checks and `depends_on` make each service wait only for what it really needs.

## Known limitations

This project is meant for local use:

- Passwords are demo values stored in the repository. Production should use a secret manager.
- Elasticsearch security is turned off, and connections are not encrypted.
- Delivery is at-least-once, so an event may be processed twice if the consumer stops at the wrong moment.
- The consumer subscribes to the `customers` and `orders` topics by name. A new table has to be added in `consumer/index.js`.

## Stop

```bash
docker compose stop       # Stop and keep the data
docker compose down -v    # Remove everything, including the data
```

The SQL files in `mysql/initdb` run only when the database is empty. After changing them, run `docker compose down -v` and start again.
