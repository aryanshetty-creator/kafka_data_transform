# Blob Conecter

## What This Guide Is For

This guide shows how to connect Kafka Connect to Azure Blob Storage in a simple, repeatable way.

It is written for beginners.

If you follow this guide in order, you should be able to:

- start Kafka, Kafka Connect, SQL Server, and Kafka UI
- register the Azure Blob sink connector
- send CDC events from SQL Server into Kafka
- write those Kafka events into Azure Blob Storage
- understand the common errors and fix them yourself

This guide is based on the working setup in this project.

---

## Phase 1: Easiest Way To Make It Work

This is the fastest path.

### 1. Install These First

Before doing anything, make sure you have:

- Docker Desktop
- `docker compose`
- `bash`
- `curl`
- `python3`

Recommended:

- 6 GB to 8 GB free RAM for Docker
- at least 10 GB free disk space

Why disk space matters:

- the Azure sink image uses `cp-server-connect-base`
- that image is much bigger than the smaller Kafka Connect image
- the first build can take a while

### 2. Azure Things You Must Have Ready

You need:

- an Azure Storage Account
- a Blob container inside that account
- the Storage Account name
- the Storage Account access key

For this working project, these values were used:

- account name: `aryanblob123`
- container: `test-container`

Important:

- the container must already exist
- the access key must be valid
- public network access must allow access from your machine or Docker environment

### 3. Put Your Azure Values In The Connector Config

Open [configs/blob-sink-connector.json](/Users/aryanshetty/Downloads/working_f/configs/blob-sink-connector.json) and set:

```json
{
  "name": "azure-blob-sink-connector",
  "config": {
    "connector.class": "io.confluent.connect.azure.blob.AzureBlobStorageSinkConnector",
    "tasks.max": "1",
    "topics": "cdc-demo.CDC_Demo.dbo.Users",
    "format.class": "io.confluent.connect.azure.blob.format.json.JsonFormat",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter.schemas.enable": "false",
    "azblob.account.name": "aryanblob123",
    "azblob.account.key": "YOUR_STORAGE_KEY",
    "azblob.container.name": "test-container",
    "flush.size": "1",
    "storage.class": "io.confluent.connect.azure.blob.storage.AzureBlobStorage",
    "confluent.topic.bootstrap.servers": "kafka:9092",
    "confluent.topic.replication.factor": "1"
  }
}
```

### 4. Make Sure The Sink Image Uses The Correct Base Image

The working sink image is in [docker/connect-sink/Dockerfile](/Users/aryanshetty/Downloads/working_f/docker/connect-sink/Dockerfile):

```dockerfile
FROM confluentinc/cp-server-connect-base:7.5.0
RUN confluent-hub install --no-prompt confluentinc/kafka-connect-azure-blob-storage:2.2.0
ENV CONNECT_PLUGIN_PATH="/usr/share/java,/usr/share/confluent-hub-components"
```

This matters a lot.

Do not switch this back to the smaller `cp-kafka-connect` image for this connector unless you know exactly what is bundled and what is missing.

### 5. Make Sure Docker Compose Uses The Correct Plugin Path

In [docker-compose.yml](/Users/aryanshetty/Downloads/working_f/docker-compose.yml), the sink service must include:

```yaml
CONNECT_PLUGIN_PATH: "/usr/share/java,/usr/share/confluent-hub-components"
```

This makes both the Confluent platform jars and the installed Azure plugin available.

### 6. Start Everything

From the project root:

```bash
bash scripts/setup.sh
```

What this script does:

- stops old containers
- builds and starts the stack
- waits for SQL Server
- initializes the demo database and CDC
- waits for source and sink Connect workers
- registers both connectors
- checks that both connectors are really `RUNNING`

### 7. Verify Both Connectors

Check source connector:

```bash
curl -s http://localhost:8083/connectors/sqlserver-cdc-connector/status | python3 -m json.tool
```

Check sink connector:

```bash
curl -s http://localhost:8084/connectors/azure-blob-sink-connector/status | python3 -m json.tool
```

Healthy output should show:

- connector state: `RUNNING`
- task state: `RUNNING`

### 8. Send A Test Event

Easiest way:

```bash
bash scripts/test-cdc.sh
```

That script:

- checks that both connectors are running
- inserts a row into SQL Server
- waits for Debezium CDC
- reads the Kafka topic

You can also insert manually:

```bash
docker compose exec -T sqlserver /opt/mssql-tools18/bin/sqlcmd \
  -S localhost -U sa -P 'YourStrong@Passw0rd' -d CDC_Demo -No \
  -Q "INSERT INTO dbo.Users (Name) VALUES ('BlobDemoManual');"
```

### 9. See The Event In Kafka

Read Kafka topic:

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic cdc-demo.CDC_Demo.dbo.Users \
  --from-beginning \
  --max-messages 10 \
  --timeout-ms 10000
```

You can also open Kafka UI:

- `http://localhost:8080`

### 10. See The File In Azure Blob Storage

The connector writes files like this:

```text
topics/cdc-demo.CDC_Demo.dbo.Users/partition=0/cdc-demo.CDC_Demo.dbo.Users+0+0000000000.json
```

In this working setup, files were successfully written under:

```text
test-container/topics/cdc-demo.CDC_Demo.dbo.Users/partition=0/
```

---

## What To Look Out For Before You Start

These are the main things beginners usually miss:

### 1. The Container Must Exist

Kafka Connect will not create your Azure Blob container for you in a safe, predictable way for this workflow.

Create it first in Azure.

### 2. One Broker Means Replication Factor Must Be `1`

This project uses a single Kafka broker.

So these must be `1` where needed:

- Kafka Connect internal topics
- Confluent license topic for the commercial connector

That is why this setting is required in the sink connector:

```json
"confluent.topic.replication.factor": "1"
```

### 3. The Connector Is Commercial

The Azure Blob sink connector is a Confluent commercial connector.

Important practical note:

- it can run with a trial license
- but it still needs its internal Confluent license topic to be created correctly
- in a one-broker setup, that topic creation will fail if replication factor stays at `3`

### 4. Do Not Narrow The Plugin Path Too Much

If the plugin path only points to the plugin folder and not the platform jars, the sink can fail during startup.

Use:

```text
/usr/share/java,/usr/share/confluent-hub-components
```

### 5. First Build Can Be Slow

This is normal.

The `cp-server-connect-base` image is large.

### 6. Store Secrets Carefully

Do not keep real access keys hard-coded in public repos.

Better options for real projects:

- environment variables
- `.env` files not committed to git
- Docker secrets
- secret managers

---

## Why This Setup Works

Here is the simple chain:

1. SQL Server writes data into `CDC_Demo.dbo.Users`
2. SQL Server CDC captures the change
3. Debezium source connector sends the event into Kafka topic `cdc-demo.CDC_Demo.dbo.Users`
4. Azure Blob sink connector reads that Kafka topic
5. Kafka Connect writes JSON files into Azure Blob Storage

This means the sink does not care about SQL Server directly.

It only cares about:

- Kafka topic name
- Azure account
- Azure key
- Azure container

So in a new project, if you already have a Kafka topic, you can reuse the sink side without SQL Server and Debezium.

---

## Exact Working Commands

### Build And Start Everything

```bash
bash scripts/setup.sh
```

### Stop Everything

```bash
bash scripts/stop.sh
```

### Rebuild Only The Sink Service

Use this if you changed the sink Dockerfile or sink-related settings:

```bash
docker compose up -d --build connect-sink
```

### See Running Containers

```bash
docker compose ps
```

### Check Source Connector Status

```bash
curl -s http://localhost:8083/connectors/sqlserver-cdc-connector/status | python3 -m json.tool
```

### Check Sink Connector Status

```bash
curl -s http://localhost:8084/connectors/azure-blob-sink-connector/status | python3 -m json.tool
```

### Register The Sink Connector Manually

Delete old sink connector:

```bash
curl -X DELETE http://localhost:8084/connectors/azure-blob-sink-connector
```

Create sink connector again:

```bash
curl -X POST http://localhost:8084/connectors \
  -H "Content-Type: application/json" \
  -d @configs/blob-sink-connector.json
```

### See Sink Logs

```bash
docker compose logs --tail=100 connect-sink
```

### See Source Logs

```bash
docker compose logs --tail=100 connect-source
```

### Run A Demo Test

```bash
bash scripts/test-cdc.sh
```

---

## What Errors We Faced And How We Fixed Them

This section is the real-life troubleshooting part.

### Error 1: Wrong Connector Class Name

Symptom:

- Kafka Connect said it could not find the connector class

Cause:

- an incorrect class name was used earlier

Correct value:

```json
"connector.class": "io.confluent.connect.azure.blob.AzureBlobStorageSinkConnector"
```

Fix:

- use the exact connector class above

### Error 2: Sink Connector Failed With `NoClassDefFoundError`

Symptom:

- connector status was `FAILED`
- trace showed:

```text
java.lang.NoClassDefFoundError: io/confluent/license/InvalidLicenseException
```

Cause:

- the sink was built on the wrong base image for this connector runtime
- the sink worker plugin path was too narrow

Fix:

- changed the sink image to `confluentinc/cp-server-connect-base:7.5.0`
- installed the connector there
- set:

```text
CONNECT_PLUGIN_PATH="/usr/share/java,/usr/share/confluent-hub-components"
```

### Error 3: License Topic Could Not Be Created

Symptom:

- connector status was `FAILED`
- trace showed:

```text
License topic could not be created
InvalidReplicationFactorException
```

Cause:

- the Confluent connector tried to create its internal license topic with replication factor `3`
- this project only has `1` broker

Fix:

added this to the sink config:

```json
"confluent.topic.replication.factor": "1"
```

### Error 4: Setup Script Deleted The Wrong Connector Name

Symptom:

- recreating the connector looked inconsistent
- old connector state could remain

Cause:

- the script tried to delete `blob-sink-connector`
- the actual connector name was `azure-blob-sink-connector`

Fix:

- made the script use the real connector name everywhere

### Error 5: Script Said “Registered” Even When The Connector Was Actually Broken

Symptom:

- connector POST returned success
- but connector state later became `FAILED`

Cause:

- registration success is not the same as runtime success

Fix:

- updated `scripts/setup.sh` to poll connector status
- it now waits until the connector and task are really `RUNNING`

### Error 6: Beginner Confusion Between “Container Up” And “Connector Working”

Symptom:

- Docker container was healthy
- but the connector inside it was not actually working

Fix:

always check:

```bash
curl -s http://localhost:8084/connectors/azure-blob-sink-connector/status | python3 -m json.tool
```

Do not rely only on:

```bash
docker compose ps
```

---

## How To Reuse This In A New Project

If you want to use this in a new project, these are the only things you really need to change first:

### Required Changes

1. Change Azure values in `configs/blob-sink-connector.json`
2. Change the topic name in `configs/blob-sink-connector.json`
3. If you are not using SQL Server CDC, remove the Debezium side and point the sink to any Kafka topic you already produce to

### If You Want To Sink A Different Topic

Example:

```json
"topics": "my-new-topic"
```

That is enough for the sink side, as long as:

- the topic exists or will receive messages
- the message format matches your converter setup

### If You Want To Keep JSON Without Schemas

Keep:

```json
"key.converter": "org.apache.kafka.connect.json.JsonConverter",
"value.converter": "org.apache.kafka.connect.json.JsonConverter",
"key.converter.schemas.enable": "false",
"value.converter.schemas.enable": "false"
```

### If You Want More Than One Record Per Blob File

Change:

```json
"flush.size": "1"
```

For example:

```json
"flush.size": "100"
```

That will reduce the number of tiny files.

For demos, `1` is best because every event becomes visible quickly.

---

## Beginner Troubleshooting Checklist

If it does not work, check in this order:

### 1. Is Docker Running?

```bash
docker compose ps
```

### 2. Is Kafka Healthy?

```bash
docker compose logs --tail=50 kafka
```

### 3. Is Source Connect Reachable?

```bash
curl http://localhost:8083/
```

### 4. Is Sink Connect Reachable?

```bash
curl http://localhost:8084/
```

### 5. Is The Source Connector `RUNNING`?

```bash
curl -s http://localhost:8083/connectors/sqlserver-cdc-connector/status | python3 -m json.tool
```

### 6. Is The Sink Connector `RUNNING`?

```bash
curl -s http://localhost:8084/connectors/azure-blob-sink-connector/status | python3 -m json.tool
```

### 7. Does Kafka Actually Have Messages?

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic cdc-demo.CDC_Demo.dbo.Users \
  --from-beginning \
  --max-messages 10 \
  --timeout-ms 10000
```

### 8. Are Azure Writes Succeeding?

```bash
docker compose logs --tail=100 connect-sink
```

Look for:

- successful `PUT` requests to `blob.core.windows.net`
- `FILES COMMITTED`

### 9. If Azure Is Rejecting Requests

Check:

- account name
- account key
- container name
- firewall or network rules
- whether the container exists

Common Azure-side failure signs:

- `403` means auth or permission problem
- `404` often means wrong container or storage path

---

## Final Working Result In This Project

This project was verified working with:

- source connector: `sqlserver-cdc-connector`
- sink connector: `azure-blob-sink-connector`
- Kafka topic: `cdc-demo.CDC_Demo.dbo.Users`
- Azure storage account: `aryanblob123`
- Azure container: `test-container`

The sink successfully wrote files like:

```text
topics/cdc-demo.CDC_Demo.dbo.Users/partition=0/cdc-demo.CDC_Demo.dbo.Users+0+0000000000.json
topics/cdc-demo.CDC_Demo.dbo.Users/partition=0/cdc-demo.CDC_Demo.dbo.Users+0+0000000001.json
topics/cdc-demo.CDC_Demo.dbo.Users/partition=0/cdc-demo.CDC_Demo.dbo.Users+0+0000000002.json
```

---

## Best Practice Recommendation For Future Projects

For demos:

- use `flush.size=1`
- keep one broker
- keep `confluent.topic.replication.factor=1`
- verify through logs and connector status

For real projects:

- do not hard-code secrets
- use larger `flush.size`
- consider multi-broker Kafka
- consider secret management
- monitor Connect logs and connector health continuously

---

## Short Version

If you only remember five things, remember these:

1. Use `cp-server-connect-base` for the Azure Blob sink image
2. Use `CONNECT_PLUGIN_PATH="/usr/share/java,/usr/share/confluent-hub-components"`
3. Set `"confluent.topic.replication.factor": "1"` for one broker
4. Make sure the Azure container already exists
5. Always check connector `status`, not just whether Docker is up
