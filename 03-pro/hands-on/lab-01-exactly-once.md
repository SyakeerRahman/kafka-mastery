# Lab 1 — Exactly-once between Kafka topics

**Goal:** build a consume-process-produce pipeline that survives crashes without producing duplicate output downstream.

**Time:** ~45 min.

**You'll practice:** transactional producer, `send_offsets_to_transaction`, `read_committed`, zombie fencing.

**Prereq:** Pro tier lessons 1–2. Sample-project cluster running.

---

## Step 1 — Two topics

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
  --create --topic input --partitions 3 --replication-factor 1

docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
  --create --topic output --partitions 3 --replication-factor 1
```

## Step 2 — A transactional pipeline

Save as `sample-project/eos_pipeline.py`:

```python
import json
import os
from confluent_kafka import Producer, Consumer, KafkaException

BOOTSTRAP = "localhost:9092"
TXN_ID = os.environ.get("TXN_ID", "pipeline-1")

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": "eos-pipeline",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "isolation.level": "read_committed",
})

producer = Producer({
    "bootstrap.servers": BOOTSTRAP,
    "enable.idempotence": True,
    "transactional.id": TXN_ID,
    "acks": "all",
})
producer.init_transactions()

consumer.subscribe(["input"])

try:
    while True:
        msgs = consumer.consume(num_messages=10, timeout=1.0)
        if not msgs:
            continue
        producer.begin_transaction()
        try:
            for msg in msgs:
                if msg.error():
                    raise KafkaException(msg.error())
                data = json.loads(msg.value())
                data["processed"] = True
                producer.produce("output", key=msg.key(), value=json.dumps(data))
            producer.send_offsets_to_transaction(
                consumer.position(consumer.assignment()),
                consumer.consumer_group_metadata(),
            )
            producer.commit_transaction()
            print(f"committed {len(msgs)} records")
        except Exception as e:
            producer.abort_transaction()
            print(f"aborted: {e}")
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
```

## Step 3 — Feed it

In a second terminal, produce 100 records:

```python
# feed.py
import json
from confluent_kafka import Producer
p = Producer({"bootstrap.servers": "localhost:9092"})
for i in range(100):
    p.produce("input", key=f"k{i%5}", value=json.dumps({"id": i}))
p.flush()
print("produced 100")
```

```bash
python feed.py
```

## Step 4 — Run the pipeline

```bash
python eos_pipeline.py
```

You'll see commits in batches of up to 10. Once it's caught up, `Ctrl+C`.

## Step 5 — Verify output, with read_committed

```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic output \
  --from-beginning --isolation-level read_committed --timeout-ms 5000
```

100 records, exactly. Each one has `"processed": true`.

## Step 6 — Prove the no-duplicate guarantee

Now do this:

1. Kill the pipeline.
2. Re-run `feed.py` to add 100 more input records.
3. Start the pipeline with the same `TXN_ID=pipeline-1`.
4. Halfway through, `Ctrl+C` it. Then start it again.

Read `output` with `--isolation-level read_committed` — count the records. You should see exactly 200.

Now read with `--isolation-level read_uncommitted` (the default). You may see *more* than 200 — that's writes from aborted transactions. The commit markers tell `read_committed` which to ignore.

## Step 7 — Zombie fencing

In one terminal:

```bash
TXN_ID=pipeline-1 python eos_pipeline.py
```

In another:

```bash
TXN_ID=pipeline-1 python eos_pipeline.py
```

Both have the same transactional ID. The first one will be **fenced**: its next attempted commit will fail because the broker has bumped its epoch. Watch the error in terminal 1.

This is exactly what protects you from "GC pause made the broker think we died, replacement started, original wakes up and writes garbage."

## Break it on purpose

1. **Random transactional ID.** Change to `TXN_ID = str(uuid.uuid4())`. Now restarts can't fence anything. Demonstrate by running two copies — both happily produce, you get duplicates.

2. **read_uncommitted consumer.** Read the output topic with `--isolation-level read_uncommitted`. You may see records that are part of aborted transactions. EOS is gone the moment downstream reads dirty.

3. **External side effect.** Add a `print()` that simulates a DB write inside the transaction. Crash after the print but before `commit_transaction()`. The Kafka writes roll back. The print already happened. **Kafka transactions are not your DB transactions.**

## Checkpoint

1. Why must `transactional.id` be stable, not random?
2. What does `isolation.level=read_committed` cost in latency, and why?
3. If your processing makes an HTTP call to an external service, can Kafka transactions roll it back?
4. You restart the pipeline cleanly. Why doesn't `read_committed` see duplicate output, even though the consumer may have seen the same input records again?

→ Next: [lab-02-performance-tuning.md](lab-02-performance-tuning.md)
