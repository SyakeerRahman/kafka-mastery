# 6. Kafka Connect

## The one-sentence answer

Kafka Connect is **a separate service that runs pre-built connectors** — source connectors copy data from systems *into* Kafka, sink connectors copy data from Kafka *out* — so you don't write that boilerplate yourself.

## The mental model

```
+-------------+    source     +--------+    sink     +-------------+
|  Postgres   │ ──connector──►│ Kafka  │──connector─►│  S3 / DB    │
+-------------+               +--------+              +-------------+
                                   ▲
                            +---------------+
                            │ Kafka Connect │ (separate JVM cluster)
                            │ workers       │
                            +---------------+
```

Connect workers are stateless processes. You give them a connector config; they read it, run the connector code, manage offsets in internal Kafka topics, and survive restarts.

## What's in the ecosystem

The connectors most teams actually use:

| System | Connector | Direction |
|---|---|---|
| Postgres/MySQL CDC | Debezium | Source |
| S3 / GCS / ADLS | Confluent / community | Sink |
| Elasticsearch | Confluent | Sink |
| JDBC (generic DBs) | Confluent JDBC | Both |
| MongoDB | MongoDB Atlas | Both |
| Snowflake / BigQuery | Vendor connectors | Sink |
| HTTP | Confluent HTTP | Sink |

There are hundreds more. Check the [Confluent Hub](https://www.confluent.io/hub/) before writing custom code.

## When to use Connect vs custom code

| Use Connect when | Write custom code when |
|---|---|
| A reputable connector exists for your system | None exists, and you only need one direction |
| You'd write similar boilerplate anyway | You need very specific transformation logic |
| You want CDC from a database | You're doing serious stream processing (use Kafka Streams or Flink instead) |
| You want at-least-once delivery to a known sink | Exactly-once delivery to a non-trivial sink (Connect's EOS support is limited) |

## A minimal source connector (JDBC pulling from Postgres)

```json
{
  "name": "pg-source",
  "config": {
    "connector.class": "io.confluent.connect.jdbc.JdbcSourceConnector",
    "tasks.max": "1",
    "connection.url": "jdbc:postgresql://postgres:5432/app",
    "connection.user": "kafka",
    "connection.password": "***",
    "topic.prefix": "pg.",
    "mode": "incrementing",
    "incrementing.column.name": "id"
  }
}
```

POST that JSON to Connect's REST API:

```bash
curl -X POST -H "Content-Type: application/json" \
  --data @pg-source.json http://connect:8083/connectors
```

The connector starts; rows land in topic `pg.<table>`.

## A minimal sink connector (S3)

```json
{
  "name": "s3-sink",
  "config": {
    "connector.class": "io.confluent.connect.s3.S3SinkConnector",
    "tasks.max": "3",
    "topics": "orders",
    "s3.bucket.name": "my-bucket",
    "s3.region": "us-east-1",
    "format.class": "io.confluent.connect.s3.format.parquet.ParquetFormat",
    "partitioner.class": "io.confluent.connect.storage.partitioner.TimeBasedPartitioner",
    "path.format": "'year='YYYY/'month='MM/'day='dd",
    "rotate.interval.ms": "60000"
  }
}
```

Now `orders` records land as Parquet files in S3, partitioned by date. Restart? It picks up where it left off because Connect stored its offsets.

## CDC with Debezium

This is the killer use case. Debezium tails Postgres/MySQL/Oracle replication logs and emits a Kafka topic per table:

```
+-----------+   replication   +----------+   topic per table
| Postgres  │ ─────────────► │ Debezium │ ─────────────────► Kafka
+-----------+                +----------+
```

You get every row change as an event, with the before/after image. The downstream world can be event-driven without your application code emitting events. Many "we should emit events from our service" debates can be skipped by running Debezium.

## Where Connect runs

Two deployment modes:

| Mode | What it is | Use when |
|---|---|---|
| **Distributed** | A cluster of workers; configs stored in Kafka | Production. Always. |
| **Standalone** | A single process, config in a file | Local dev only |

Run at least 3 distributed workers. They form their own group, partition the connector tasks, and rebalance on failure.

## What can go wrong

- **Bad config** → connector goes into `FAILED` state. Hit `/connectors/<name>/status` and read the error.
- **Schema mismatch** → records hit a sink that doesn't accept them. You'll see deserialization errors. Connect has a "dead letter queue" topic you can configure.
- **Slow sink** → Connect backs up, lag on the source topic grows.
- **Connector plugin missing** → workers can't load the class. Plugin path must include the connector's JAR.

## Common pitfalls

- Treating Connect as a transformation engine. It's not. Use Single Message Transforms for trivial stuff (drop field, rename topic); use a stream processor for anything real.
- Running Connect on the broker hosts → contention. Run them on their own boxes.
- One Connect cluster for everything across all teams → noisy neighbors. Split when you outgrow it.
- Skipping the schema decision. Connect ↔ Schema Registry is where most teams formalize their schemas.

## What's next

Production deployment patterns: security, multi-region, mirror-maker.

→ [07-production-patterns.md](07-production-patterns.md)
