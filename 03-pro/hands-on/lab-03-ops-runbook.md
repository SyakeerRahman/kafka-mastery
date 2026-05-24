# Lab 3 — Operations runbook drill

**Goal:** simulate three real incidents and resolve each one without restoring from backup.

**Time:** ~45 min.

**You'll practice:** offset reset, lag triage, topic config recovery, deleted-topic recovery (and its limits).

**Prereq:** Pro tier lessons 5 and 7. Sample-project cluster running.

---

## Incident 1 — Runaway consumer lag

### Setup

Create a topic and bury the consumer in records:

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
  --create --topic events --partitions 3 --replication-factor 1
```

Save as `lab3/dump.py`:

```python
import json, time
from confluent_kafka import Producer
p = Producer({"bootstrap.servers": "localhost:9092", "linger.ms": 20})
for i in range(200000):
    p.produce("events", key=f"k{i%100}", value=json.dumps({"id": i}))
    if i % 10000 == 0:
        p.poll(0)
p.flush()
print("done")
```

```bash
python lab3/dump.py
```

Now start a slow consumer in another terminal:

```python
# lab3/slow_consumer.py
import time
from confluent_kafka import Consumer
c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "slow",
    "auto.offset.reset": "earliest",
})
c.subscribe(["events"])
while True:
    msg = c.poll(1.0)
    if msg and not msg.error():
        time.sleep(0.05)   # artificially slow
```

```bash
python lab3/slow_consumer.py
```

### Triage

In a third terminal:

```bash
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe --group slow
```

Lag is huge and growing. You're paged. **What do you do?**

Walk through it:

1. Is the consumer alive? `--describe` shows `CONSUMER-ID` and `HOST` populated. Yes.
2. Is the cluster healthy? `kafka-topics --describe --topic events` shows ISR matches Replicas. Yes.
3. Is one partition disproportionately behind? Check the LAG column — should be roughly even.
4. Is the consumer process CPU-bound? Look at the host. (In our case it's `time.sleep`, not CPU.)

### Resolve

You have three real options. Pick deliberately:

1. **Scale out.** Start two more consumers in the same group. Lag drops as parallelism increases. (`python lab3/slow_consumer.py` in two more terminals.)

2. **Skip ahead.** Critical traffic only matters from "now"; the backlog is lost cause. Stop all consumers, then:

   ```bash
   docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
     --group slow --topic events --reset-offsets --to-latest --execute
   ```

   Restart consumers. Lag is now zero; old data abandoned.

3. **Rewind to a point in time.** You realize you skipped past a bug fix window and need to reprocess:

   ```bash
   docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
     --group slow --topic events \
     --reset-offsets --to-datetime 2026-05-24T00:00:00.000 --execute
   ```

Try each. Document which you'd pick in production and why.

## Incident 2 — Disk filling up

### Setup

Set a stupidly-long retention on a topic:

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
  --create --topic boom --partitions 1 --replication-factor 1

docker exec -it kafka kafka-configs --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name boom \
  --alter --add-config retention.ms=-1
```

`retention.ms=-1` means "forever". Combined with a producer that never stops, your disk fills.

Pump data:

```python
# lab3/firehose.py
import json
from confluent_kafka import Producer
p = Producer({"bootstrap.servers": "localhost:9092", "linger.ms": 50})
i = 0
while True:
    p.produce("boom", value=json.dumps({"i": i, "padding": "x" * 1000}))
    i += 1
    if i % 50000 == 0:
        p.poll(0); print(i)
```

```bash
python lab3/firehose.py
```

Let it run for a minute, then `Ctrl+C`.

### Triage

```bash
docker exec -it kafka kafka-log-dirs --bootstrap-server localhost:9092 \
  --describe --topic-list boom
```

Find `size` in the output. It's growing without bound. Production-equivalent: disk free is dropping.

### Resolve

Two parts: stop the bleeding, then clean up.

1. **Stop the bleeding:**

   ```bash
   docker exec -it kafka kafka-configs --bootstrap-server localhost:9092 \
     --entity-type topics --entity-name boom \
     --alter --add-config retention.ms=300000
   ```

   5 minutes. Wait. Re-check disk size — it shrinks as segments roll and old ones get deleted.

2. **Long-term:** add a default broker-wide retention so no team can ship a forever-topic by accident. (In your sample compose: `KAFKA_LOG_RETENTION_MS=604800000` and refuse `-1` via policy.)

## Incident 3 — Accidentally deleted topic

### Setup

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
  --create --topic critical --partitions 3 --replication-factor 1

docker exec -it kafka kafka-console-producer \
  --bootstrap-server localhost:9092 --topic critical
# type some lines, Ctrl+C
```

Now the "incident":

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
  --delete --topic critical
```

### Triage and the painful truth

You can recreate the topic. The data is gone. There's no built-in undelete.

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
  --create --topic critical --partitions 3 --replication-factor 1

docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic critical --from-beginning --timeout-ms 3000
```

Empty. The records that existed before deletion are not recoverable from Kafka.

### Resolve

In production this is where you go to:

- The upstream source (the database, the API, the source-of-truth). Replay from there.
- The downstream sink. If you S3-sinked the topic, the data is in S3; you can reload to a new topic.

This is why **important topics get sinked to durable storage**. Kafka is a streaming layer, not the system of record.

Going forward: add an ACL that blocks `Delete` on production topics for non-admin users:

```bash
docker exec -it kafka kafka-acls --bootstrap-server localhost:9092 \
  --add --deny-principal User:ANONYMOUS \
  --operation Delete --topic '*'
```

(adjust principals for your auth setup.)

## Checkpoint

1. Faced with growing consumer lag, what are the three legitimate responses, and how do you choose?
2. Why is `retention.ms=-1` a disk bomb, and how would you prevent it at the broker level?
3. A teammate just `--delete`d a prod topic. What's recoverable from Kafka, and what isn't?
4. Which of the three incidents would a healthy on-call rotation **not have to learn live** — i.e. what runbook entries would have helped?

You're done with the pro tier. Return to the [tier README](../README.md) for the final checkpoint.
