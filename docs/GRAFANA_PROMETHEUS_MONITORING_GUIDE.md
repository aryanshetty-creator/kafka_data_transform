# Grafana & Prometheus Monitoring - Beginner's Complete Guide

## What is Prometheus?

Prometheus is a **metrics collection and storage system**. It periodically "scrapes" (pulls) numeric data from your services (like Kafka, Kafka Connect) and stores it as time-series data. Think of it like a data logger that checks your services every 15 seconds and records values like "how many messages per second?" or "how many tasks are running?"

## What is Grafana?

Grafana is a **visualization/dashboard tool**. It reads the data stored in Prometheus and displays it as graphs, gauges, and tables. It's the pretty UI where you see your monitoring dashboards.

## How They Work Together (Flow)

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│  Kafka / Connect │────▶│   Prometheus     │────▶│    Grafana       │
│  (JMX Exporter)  │     │  (Scrapes every  │     │  (Reads from     │
│  Exposes metrics  │     │   15 seconds)    │     │   Prometheus)    │
│  on HTTP ports    │     │  Stores data     │     │  Shows dashboards│
└─────────────────┘     └─────────────────┘     └─────────────────┘
     Port 7071-7074           Port 9090              Port 3000
```

**The chain is:**
1. Your app (Kafka/Connect) → exposes raw metrics via JMX Exporter on an HTTP port
2. Prometheus → scrapes those HTTP endpoints and stores the numbers
3. Grafana → queries Prometheus and renders charts

---

## Step-by-Step: How to Add Monitoring to Your Project

### STEP 1: Download JMX Prometheus Exporter JAR

The JMX exporter is a Java agent that runs alongside your Kafka/Connect JVM processes. It translates Java JMX metrics into Prometheus-readable format.

Download it into your project:

```bash
mkdir -p monitoring/jmx-exporter
curl -sL https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/0.17.2/jmx_prometheus_javaagent-0.17.2.jar \
    -o monitoring/jmx-exporter/jmx_prometheus_javaagent.jar
```

> **IMPORTANT:** Use version **0.17.2**, NOT 0.20.0. Version 0.20.0 has a bug where metric names get values appended to them (see Errors section below).

---

### STEP 2: Create JMX Exporter Config for Kafka Broker

Create file: `monitoring/jmx-exporter/kafka-broker.yml`

```yaml
lowercaseOutputName: true
lowercaseOutputLabelNames: true

rules:
  # Kafka Broker Metrics
  - pattern: kafka.server<type=BrokerTopicMetrics, name=(.+)><>(\w+)
    name: kafka_server_brokertopicmetrics_$1_$2
    type: GAUGE

  - pattern: kafka.server<type=ReplicaManager, name=(.+)><>(\w+)
    name: kafka_server_replicamanager_$1_$2
    type: GAUGE

  - pattern: kafka.controller<type=KafkaController, name=(.+)><>(\w+)
    name: kafka_controller_kafkacontroller_$1_$2
    type: GAUGE

  - pattern: kafka.network<type=RequestMetrics, name=RequestsPerSec, request=(.+), version=(.+)><>(\w+)
    name: kafka_network_requestmetrics_requests_per_sec
    type: GAUGE
    labels:
      request: $1
      version: $2

  - pattern: kafka.server<type=KafkaRequestHandlerPool, name=RequestHandlerAvgIdlePercent><>(\w+)
    name: kafka_server_kafkarequesthandlerpool_requesthandleravgidlepercent_$1
    type: GAUGE

  # Log size per topic/partition
  - pattern: kafka.log<type=Log, name=Size, topic=(.+), partition=(.+)><>Value
    name: kafka_log_log_size
    type: GAUGE
    labels:
      topic: $1
      partition: $2
```

**What this does:** It tells the JMX exporter HOW to translate Java MBean names into Prometheus metric names. Each `pattern` matches a JMX MBean and the `name` defines what it becomes in Prometheus.

---

### STEP 3: Create JMX Exporter Config for Kafka Connect

Create file: `monitoring/jmx-exporter/kafka-connect.yml`

```yaml
lowercaseOutputName: true
lowercaseOutputLabelNames: true

rules:
  # Connector Metrics
  - pattern: 'kafka.connect<type=connector-metrics, connector=(.+), (.+)><>(.+): (.+)'
    name: kafka_connect_connector_metrics_$3
    type: GAUGE
    labels:
      connector: $1

  - pattern: 'kafka.connect<type=connector-metrics, connector=(.+)><>(.+): (.+)'
    name: kafka_connect_connector_metrics_$2
    type: GAUGE
    labels:
      connector: $1

  # Task Metrics (running ratio, batch size, commit times)
  - pattern: 'kafka.connect<type=connector-task-metrics, connector=(.+), task=(.+), (.+)><>(.+): (.+)'
    name: kafka_connect_connector_task_metrics_$4
    type: GAUGE
    labels:
      connector: $1
      task: $2

  - pattern: 'kafka.connect<type=connector-task-metrics, connector=(.+), task=(.+)><>(.+): (.+)'
    name: kafka_connect_connector_task_metrics_$3
    type: GAUGE
    labels:
      connector: $1
      task: $2

  # Source Task Metrics (records polled, written)
  - pattern: 'kafka.connect<type=source-task-metrics, connector=(.+), task=(.+), (.+)><>(.+): (.+)'
    name: kafka_connect_source_task_metrics_$4
    type: GAUGE
    labels:
      connector: $1
      task: $2

  - pattern: 'kafka.connect<type=source-task-metrics, connector=(.+), task=(.+)><>(.+): (.+)'
    name: kafka_connect_source_task_metrics_$3
    type: GAUGE
    labels:
      connector: $1
      task: $2

  # Sink Task Metrics (records sent, read rate)
  - pattern: 'kafka.connect<type=sink-task-metrics, connector=(.+), task=(.+), (.+)><>(.+): (.+)'
    name: kafka_connect_sink_task_metrics_$4
    type: GAUGE
    labels:
      connector: $1
      task: $2

  - pattern: 'kafka.connect<type=sink-task-metrics, connector=(.+), task=(.+)><>(.+): (.+)'
    name: kafka_connect_sink_task_metrics_$3
    type: GAUGE
    labels:
      connector: $1
      task: $2

  # Worker Metrics (connector count, task count)
  - pattern: 'kafka.connect<type=connect-worker-metrics, (.+)><>(.+): (.+)'
    name: kafka_connect_worker_metrics_$2
    type: GAUGE

  - pattern: 'kafka.connect<type=connect-worker-metrics><>(.+): (.+)'
    name: kafka_connect_worker_metrics_$1
    type: GAUGE

  # Worker Rebalance Metrics
  - pattern: 'kafka.connect<type=connect-worker-rebalance-metrics, (.+)><>(.+): (.+)'
    name: kafka_connect_worker_rebalance_metrics_$2
    type: GAUGE

  - pattern: 'kafka.connect<type=connect-worker-rebalance-metrics><>(.+): (.+)'
    name: kafka_connect_worker_rebalance_metrics_$1
    type: GAUGE
```

> **KEY POINT:** Notice the patterns use `(.+): (.+)` format with quotes. This is critical for Kafka Connect's MBeans which include a `name=null` attribute. Without this format, metric names get corrupted.

---

### STEP 4: Attach JMX Exporter to Kafka Broker (docker-compose.yml)

In your Kafka service, add the `KAFKA_OPTS` environment variable and volume mounts:

```yaml
services:
  kafka:
    image: apache/kafka:3.7.0
    ports:
      - "9092:9092"
      - "7071:7071"       # <-- JMX exporter port (MUST be exposed)
    environment:
      # ... your normal Kafka settings ...
      # THIS LINE attaches the JMX exporter as a Java agent:
      KAFKA_OPTS: "-javaagent:/opt/jmx-exporter/jmx_prometheus_javaagent.jar=7071:/opt/jmx-exporter/kafka-broker.yml"
    volumes:
      # Mount the JAR file and config into the container:
      - ./monitoring/jmx-exporter/jmx_prometheus_javaagent.jar:/opt/jmx-exporter/jmx_prometheus_javaagent.jar:ro
      - ./monitoring/jmx-exporter/kafka-broker.yml:/opt/jmx-exporter/kafka-broker.yml:ro
    healthcheck:
      # IMPORTANT: Must unset KAFKA_OPTS in healthcheck to avoid port conflict!
      test: ["CMD-SHELL", "KAFKA_OPTS='' /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list"]
      interval: 10s
      timeout: 5s
      retries: 10
      start_period: 15s
```

**What `KAFKA_OPTS` does:** It tells the JVM to load the JMX exporter agent which starts an HTTP server on port 7071 that serves metrics in Prometheus format.

---

### STEP 5: Attach JMX Exporter to Kafka Connect (Dockerfile)

In each Connect Dockerfile, install the JMX exporter JAR:

```dockerfile
FROM confluentinc/cp-kafka-connect:7.5.0
USER root
# ... your connector plugin installs ...

# Install JMX Prometheus exporter for monitoring
RUN mkdir -p /opt/jmx-exporter \
    && curl -sL https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/0.17.2/jmx_prometheus_javaagent-0.17.2.jar \
    -o /opt/jmx-exporter/jmx_prometheus_javaagent.jar
```

Then in `docker-compose.yml` for each Connect service, add the environment variable and volume:

```yaml
  connect-source:
    build: ./docker/connect-source
    ports:
      - "8083:8083"
      - "7072:7072"       # <-- JMX exporter port
    environment:
      # ... your normal Connect settings ...
      # Attach JMX exporter (different port per Connect worker!):
      KAFKA_OPTS: "-javaagent:/opt/jmx-exporter/jmx_prometheus_javaagent.jar=7072:/opt/jmx-exporter/kafka-connect.yml"
    volumes:
      # Mount the config file (JAR is already in the image from Dockerfile):
      - ./monitoring/jmx-exporter/kafka-connect.yml:/opt/jmx-exporter/kafka-connect.yml:ro
```

**IMPORTANT:** Each Connect worker needs a DIFFERENT port number:
- connect-source → 7072
- connect-sink → 7073
- connect-jdbc-sink → 7074

---

### STEP 6: Set Up Prometheus

Create file: `monitoring/prometheus/prometheus.yml`

```yaml
global:
  scrape_interval: 15s       # How often to pull metrics
  evaluation_interval: 15s   # How often to evaluate rules

scrape_configs:
  # Kafka Broker JMX metrics
  - job_name: 'kafka'
    static_configs:
      - targets: ['kafka:7071']
        labels:
          instance: 'kafka-broker'

  # Kafka Connect Source (Debezium)
  - job_name: 'connect-source'
    static_configs:
      - targets: ['connect-source:7072']
        labels:
          instance: 'debezium-source'

  # Kafka Connect Sink (Azure Blob)
  - job_name: 'connect-sink'
    static_configs:
      - targets: ['connect-sink:7073']
        labels:
          instance: 'blob-sink'

  # Kafka Connect JDBC Sink
  - job_name: 'connect-jdbc-sink'
    static_configs:
      - targets: ['connect-jdbc-sink:7074']
        labels:
          instance: 'jdbc-sink'
```

**What this does:** Tells Prometheus which HTTP endpoints to scrape, how often, and what labels to attach to the metrics.

Add to `docker-compose.yml`:

```yaml
  prometheus:
    image: prom/prometheus:v2.51.0
    container_name: prometheus
    ports:
      - "9090:9090"
    volumes:
      - ./monitoring/prometheus/prometheus.yml:/etc/prometheus/prometheus.yml:ro
      - prometheus-data:/prometheus
    command:
      - '--config.file=/etc/prometheus/prometheus.yml'
      - '--storage.tsdb.retention.time=7d'
    depends_on:
      kafka:
        condition: service_healthy
    networks:
      - kafka-network
```

---

### STEP 7: Set Up Grafana

#### 7a. Create Datasource Provisioning File

Create file: `monitoring/grafana/provisioning/datasources/prometheus.yml`

```yaml
apiVersion: 1

datasources:
  - name: Prometheus
    type: prometheus
    uid: prometheus          # <-- CRITICAL: must match dashboard JSON
    access: proxy
    url: http://prometheus:9090
    isDefault: true
    editable: true
```

> **VERY IMPORTANT:** The `uid: prometheus` MUST match the `"datasource": { "uid": "prometheus" }` in your dashboard JSON. If they don't match, panels show "No data".

#### 7b. Create Dashboard Provisioning File

Create file: `monitoring/grafana/provisioning/dashboards/dashboard.yml`

```yaml
apiVersion: 1

providers:
  - name: 'CDC Pipeline Dashboards'
    orgId: 1
    folder: 'CDC Pipeline'
    type: file
    disableDeletion: false
    editable: true
    options:
      path: /var/lib/grafana/dashboards
      foldersFromFilesStructure: false
```

**What this does:** Tells Grafana to automatically load dashboard JSON files from `/var/lib/grafana/dashboards` on startup.

#### 7c. Create Dashboard JSON

Create file: `monitoring/grafana/dashboards/cdc-pipeline.json`

This is a JSON file that defines all your panels. Each panel has:
- A `title`
- A `datasource` with `uid: "prometheus"` (must match Step 7a)
- `targets` with PromQL queries (the actual metric expressions)
- `fieldConfig` for display settings

Example panel:

```json
{
  "title": "Kafka Broker - Messages In Per Sec",
  "type": "timeseries",
  "datasource": { "type": "prometheus", "uid": "prometheus" },
  "targets": [
    {
      "expr": "rate(kafka_server_brokertopicmetrics_messagesinpersec_count[1m])",
      "legendFormat": "Messages In/sec"
    }
  ]
}
```

#### 7d. Add Grafana to docker-compose.yml

```yaml
  grafana:
    image: grafana/grafana:10.4.1
    container_name: grafana
    ports:
      - "3000:3000"
    environment:
      GF_SECURITY_ADMIN_USER: admin
      GF_SECURITY_ADMIN_PASSWORD: admin
      GF_USERS_ALLOW_SIGN_UP: "false"
    volumes:
      - ./monitoring/grafana/provisioning:/etc/grafana/provisioning:ro
      - ./monitoring/grafana/dashboards:/var/lib/grafana/dashboards:ro
      - grafana-data:/var/lib/grafana
    depends_on:
      - prometheus
    networks:
      - kafka-network
```

---

### STEP 8: Final Folder Structure

```
monitoring/
├── jmx-exporter/
│   ├── jmx_prometheus_javaagent.jar      ← The Java agent JAR (v0.17.2)
│   ├── kafka-broker.yml                   ← Rules for Kafka broker MBeans
│   └── kafka-connect.yml                  ← Rules for Connect MBeans
├── prometheus/
│   └── prometheus.yml                     ← Scrape config (which targets to pull from)
└── grafana/
    ├── dashboards/
    │   └── cdc-pipeline.json              ← Dashboard panels definition
    └── provisioning/
        ├── dashboards/
        │   └── dashboard.yml              ← Tells Grafana where to find dashboards
        └── datasources/
            └── prometheus.yml             ← Tells Grafana how to connect to Prometheus
```

---

### STEP 9: Start Everything

```powershell
docker-compose up -d
```

### STEP 10: Verify

1. **Check Prometheus targets:** http://localhost:9090/targets
   - All targets should show "UP" in green
2. **Login to Grafana:** http://localhost:3000
   - Username: `admin`
   - Password: `admin`
3. **Navigate:** Dashboards → CDC Pipeline → CDC Pipeline Monitoring

---

## Useful PromQL Queries (What You Can Search in Grafana/Prometheus)

| Metric | What It Shows |
|--------|---------------|
| `rate(kafka_server_brokertopicmetrics_messagesinpersec_count[1m])` | Messages flowing through Kafka per second |
| `rate(kafka_server_brokertopicmetrics_bytesinpersec_count[1m])` | Bytes in per second |
| `kafka_connect_connector_task_metrics_running_ratio` | 1.0 = connector is running, 0.0 = stopped |
| `rate(kafka_connect_source_task_metrics_source_record_poll_total[1m])` | Records polled by source connector per second |
| `rate(kafka_connect_sink_task_metrics_sink_record_send_total[1m])` | Records written by sink connector per second |
| `kafka_connect_connector_task_metrics_offset_commit_success_percentage` | % of successful offset commits (should be 1.0) |
| `kafka_connect_worker_metrics_connector_count` | Number of connectors per worker |
| `kafka_connect_worker_metrics_task_count` | Number of tasks per worker |
| `sum(kafka_log_log_size) by (topic)` | Total data size per Kafka topic |

---

## Errors We Faced & How We Fixed Them

### Error 1: `mkdir: cannot create directory '/opt/jmx-exporter': Permission denied`

**When:** Building Connect Dockerfiles

**Cause:** The Confluent Kafka Connect base images (`cp-kafka-connect:7.5.0`) run as a non-root user by default. The user doesn't have permission to create directories in `/opt/`.

**Fix:** Add `USER root` after the `FROM` line in each Dockerfile:

```dockerfile
FROM confluentinc/cp-kafka-connect:7.5.0
USER root         # <-- ADD THIS LINE
# ... rest of Dockerfile
```

---

### Error 2: Kafka Health Check Crashes with `java.net.BindException: Address in use`

**When:** `docker-compose ps` shows Kafka as "unhealthy"

**Cause:** The health check command (`kafka-topics.sh`) inherits the `KAFKA_OPTS` environment variable, which tries to start ANOTHER JMX exporter on port 7071. But port 7071 is already taken by the broker's JMX exporter!

**Fix:** Unset `KAFKA_OPTS` in the health check:

```yaml
healthcheck:
  # WRONG (will crash):
  # test: /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
  
  # CORRECT (clears KAFKA_OPTS so no JMX conflict):
  test: ["CMD-SHELL", "KAFKA_OPTS='' /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list"]
```

---

### Error 3: Grafana Dashboard Shows "No data" on All Panels

**When:** Everything is running, Prometheus shows targets as UP, but Grafana panels are empty.

**Cause:** Datasource UID mismatch. The dashboard JSON references `"datasource": { "uid": "prometheus" }` but Grafana auto-generated a different UID like `PBFA97CFB590B2093` for the Prometheus datasource.

**Fix:** Set an explicit `uid` in the datasource provisioning file:

```yaml
# monitoring/grafana/provisioning/datasources/prometheus.yml
datasources:
  - name: Prometheus
    type: prometheus
    uid: prometheus          # <-- MUST match what's in dashboard JSON
    access: proxy
    url: http://prometheus:9090
    isDefault: true
```

Then restart Grafana: `docker-compose restart grafana`

---

### Error 4: JMX Exporter Creates Broken Metric Names (e.g. `metric_name:_1_0`)

**When:** Metrics show up in Prometheus with values baked into the name like `kafka_connect_worker_metrics_connector_count:_1_0` instead of just `kafka_connect_worker_metrics_connector_count`

**Cause:** Kafka Connect MBeans have a `name=null` property in their ObjectName that doesn't match the JMX exporter patterns. When no rule matches, the default behavior creates malformed names.

**Fix:** Use the pattern format with quotes and value capture (`: (.+)` at the end):

```yaml
# WRONG (doesn't match Connect MBeans with name=null):
- pattern: kafka.connect<type=connect-worker-metrics><>(.+)
  name: kafka_connect_worker_metrics_$1

# CORRECT (handles the name=null and value properly):
- pattern: 'kafka.connect<type=connect-worker-metrics><>(.+): (.+)'
  name: kafka_connect_worker_metrics_$1
```

Also use JMX exporter version **0.17.2** instead of 0.20.0.

---

### Error 5: Docker Hub Timeout When Building Images

**When:** `docker-compose up -d` fails with `dial tcp ...:443: i/o timeout`

**Cause:** Network/firewall blocking Docker Hub access (common on corporate networks).

**Fix:** Pull images manually one by one (sometimes retrying works):

```powershell
docker pull confluentinc/cp-kafka-connect:7.5.0
docker pull confluentinc/cp-server-connect-base:7.5.0
docker pull apache/kafka:3.7.0
docker pull provectuslabs/kafka-ui:latest
docker pull prom/prometheus:v2.51.0
docker pull grafana/grafana:10.4.1
```

Then run `docker-compose up -d` again — it will use the cached images.

---

### Error 6: `docker exec kafka kafka-topics.sh` Crashes Inside Container

**When:** Running any Kafka CLI tool inside the container

**Cause:** Same as Error 2 — the `KAFKA_OPTS` env var causes the CLI to try binding the JMX exporter port.

**Fix:** Always unset `KAFKA_OPTS` before running CLI tools:

```bash
docker exec kafka bash -c "unset KAFKA_OPTS; /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list"
```

---

## Quick Reference: Ports Used

| Service | App Port | JMX/Metrics Port |
|---------|----------|-------------------|
| Kafka Broker | 9092, 9094 | 7071 |
| Connect Source (Debezium) | 8083 | 7072 |
| Connect Sink (Blob) | 8084 | 7073 |
| Connect JDBC Sink | 8085 | 7074 |
| Prometheus | 9090 | - |
| Grafana | 3000 | - |
| Kafka UI | 8080 | - |

---

## Summary

The monitoring stack is: **JMX Exporter → Prometheus → Grafana**

1. JMX Exporter turns Java metrics into HTTP endpoints
2. Prometheus scrapes those endpoints every 15 seconds
3. Grafana reads Prometheus data and renders dashboards
4. Everything is configured via YAML files and auto-provisioned on startup
