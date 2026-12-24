Homework Assignments:

Components:
MySQL
Apache Kafka
Kafka Connect (Debezium MySQL connector)
Temporal container (registers the connector config via Kafka connect api)
Node.js app
Prometheus
Grafana 
ElasticSearch 
Filebeat (Log Collector)

Operations:
- MySQL deployment in docker
  and configuration: seed data - Import tables structure, create user and Passwords, binlog
- Apache Kafka deployment (brokers deployment) in docker
  and configuration 
- Kafka connect deploy and config
- Temporal container runs, registers the connector config (Debezium MySQL connector) via Kafka connect api 
  DB Changes update/insert/delete events captured in kafka (change data capture - with Debezium MySQL Connector)
- Consumer application Node.js deployment 
  App consumes db change from Kafka topic -> logs the change to console in JSON format & increase counter per table name + operation
  in the app  memory (counters status exposed at :65530/metrics)
- Elasticsearch deployment and configuration in docker
- Filebeat Log collector deployment and configuration in docker
  Collects logs from Node.js app -> Saved them in Elastic search cluster
- Prometheus deployment and configuration in docker
- Elasticsearch Grafana datasource
- Prometheus Grafana datasource 
- Grafana deployment and configuration (one dashboard) in docker
  1. CDC table configured contains the list of cdc events from elastic
  2. A pie chart - updates in the last hour, split by operation type (insert/update/delete) - from
      Prometheus 

Events Flow:
MySQL update -> change registers in binlog -> Kafka connect Debezium MySQL Connector -> Kafka (topic) -> 
Node.js app consumes events and logs them as json + increase counter for the event per table name + operation in memory (app exposes counters at port 65530 path /metrics) -> Filebeat collects and saves logs in the elastic search node / prometheus scrape metrics (counters)  -> 
Grafana dashboard contains two graphs 
  1. CDC table configured contains the list of cdc events - from elastic
  2. A pie chart - updates in the last hour, split by operation type (insert/update/delete) - from
      Prometheus 
 
Docker compose flow (health checks required):
Mysql 
Kafka
Kafka connect
Temporal Container
Elastic search
Filebeat
prometheus
node.js app or grafana

Deliverables:
- Source code in a Git repository
- docker-compose.yml and Dockerfiles
- Database schema and seed files
- README.md: setup and running instructions
- Everything runs with a single command: docker-compose up
