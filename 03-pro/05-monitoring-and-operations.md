# 5. Monitoring and operations

## The one-sentence answer

There are a small number of things that matter when running Kafka: **consumer lag, under-replicated partitions, ISR shrink, broker disk and connection count, producer/consumer error rates** — alert on those, ignore the rest.

## The mental model — three layers

```
+--------------------------------+
|  app-layer (your producers /   |   ← producer errors, consumer lag, latency
|  consumers)                    |
+--------------------------------+
|  cluster-layer (brokers, ISRs, |   ← URP, ISR shrink, leader skew, disk
|  partitions)                   |
+--------------------------------+
|  host-layer (CPU, disk, net)   |   ← page cache hit, disk latency, network
+--------------------------------+
```

Most outages are visible at one layer before they hit the others. App-layer lag is usually the first signal of cluster-layer trouble.

## The alerts that actually fire

| Alert | What it means | Where |
|---|---|---|
| `kafka_consumergroup_lag > N for 5min` | A consumer is falling behind | App-layer |
| `kafka_under_replicated_partitions > 0 for 1min` | A broker can't keep up | Cluster |
| `kafka_isr_shrinks_total rate > X/hr` | Network or disk wobble | Cluster |
| `kafka_log_size_bytes growing past expected` | A topic's data is exploding (bad retention) | Cluster |
| `kafka_request_latency_p99 > X` | Brokers struggling | Cluster |
| `broker disk free < 20%` | About to run out | Host |
| `producer error rate > X/sec` | Something's broken between client and broker | App |
| `consumer rebalance rate > X/min` | A consumer is flapping | App |

That's the whole list to start with. Anything else is nice-to-have.

## How to instrument the JVM brokers

The broker exposes JMX. The standard pattern:

```
broker → JMX → jmx_prometheus_javaagent → Prometheus → Grafana
                                           ↓
                                         Alertmanager
```

There are well-known dashboards. The two community ones to copy:

- "Kafka Broker Overview" (Grafana ID 7589)
- "Kafka Lag Exporter" (Grafana ID 7903)

Don't roll your own from scratch. Steal the dashboards.

## Lag exporter

`kafka-consumer-groups --describe` is great for ad-hoc debugging, terrible as a metrics source. Run a lag exporter that polls `__consumer_offsets` and publishes per-group, per-partition lag as a Prometheus metric.

Options:
- [kafka-lag-exporter](https://github.com/seglo/kafka-lag-exporter)
- Confluent's `kminion`
- Built-in to Datadog/New Relic Kafka integrations

Without a lag exporter you have no alerting on the most important user-facing signal. Fix this first if you don't have it.

## Capacity sizing — the back-of-envelope

For each topic:

```
peak_records_per_second × avg_record_size_bytes × retention_seconds × replication_factor = disk needed
```

Example: 50K records/sec × 500 bytes × 7 × 86400 × 3 = 4.5 TB across the cluster.

Plan for ~50–60% utilization at peak. Disk is cheap; running out is not.

## The operations that bite

**Adding partitions.** Per the amateur tier — breaks per-key ordering from that point. Do it during a quiet window.

**Adding brokers.** Doesn't automatically move data. You need to run a **partition reassignment**:

```bash
# generate a reassignment plan
docker exec -it kafka kafka-reassign-partitions \
  --bootstrap-server localhost:9092 --generate \
  --topics-to-move-json-file topics.json \
  --broker-list "1,2,3,4"

# execute it
docker exec -it kafka kafka-reassign-partitions \
  --bootstrap-server localhost:9092 --execute \
  --reassignment-json-file reassignment.json
```

Reassignments are bandwidth-heavy. Throttle them or your live traffic will suffer.

**Rolling restart.** Restart one broker at a time, waiting for `UnderReplicatedPartitions` to return to zero before moving to the next. Skipping this is how clusters lose data.

**Deleting a topic.** It's permanent. The data is gone. Have a "are you sure" step in your tooling, especially for prod.

## Runbook entries you should have

- Consumer lag growing — what's the playbook?
- One broker shows URP > 0 — what do you check first?
- Producer error rate spikes — is it client-side or broker-side?
- We need to migrate a topic to a new partition count — what's the safe sequence?

If your team doesn't have these, write them. The lab in this tier walks through some.

## Common pitfalls

- Alerting on every JMX metric — alert fatigue, real signal lost.
- No lag exporter → you find out about lag from users.
- Letting disk go above 85% → broker enters bad states, including refusing writes.
- Restarting brokers in parallel "to save time" — exactly how you lose data.
- Forgetting that retention sets your disk floor. Topics with `retention.ms=-1` (forever) will fill the disk eventually.

## What's next

Connecting Kafka to the rest of the world: Kafka Connect.

→ [06-kafka-connect.md](06-kafka-connect.md)
