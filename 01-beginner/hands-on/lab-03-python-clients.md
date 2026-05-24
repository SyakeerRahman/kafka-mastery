# Lab 3 — Python producer and consumer

**Goal:** run the sample project's Python producer and consumer end-to-end, then watch what happens when you stop and restart the consumer.

**Time:** ~30 min.

**You'll practice:** `confluent-kafka` Python client, consumer groups, `auto.offset.reset`, committed offsets.

**Prereq:** Labs 1–2, broker running, Python 3.10+ installed on your host.

---

## Step 1 — Install and create the topic

```bash
cd sample-project
pip install -r requirements.txt
python app/admin.py create orders --partitions 3
python app/admin.py list
```

You should see `orders  partitions=3`.

## Step 2 — Start the consumer

```bash
python app/consumer.py
```

Output:

```
consuming as group=order-workers from topic=orders ...
```

Leave it running.

## Step 3 — Start the producer

In a second terminal:

```bash
cd sample-project
python app/producer.py
```

The producer emits ~2 orders/sec. In the consumer terminal you'll see them stream by:

```
p0@0 key=cust-3 order=a8e2... item=lamp qty=2
p2@0 key=cust-7 order=b441... item=mug  qty=1
p1@0 key=cust-2 order=c012... item=pen  qty=4
```

Let it run for ~30 seconds, then `Ctrl+C` the producer.

## Step 4 — Inspect lag

In a third terminal:

```bash
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe --group order-workers
```

LAG should be 0 — the consumer is keeping up. CURRENT-OFFSET and LOG-END-OFFSET match per partition.

## Step 5 — Stop the consumer, produce more, then restart

`Ctrl+C` the consumer.

Restart the producer for 10 seconds, then `Ctrl+C` it.

Restart the consumer (`python app/consumer.py`). Watch closely. It picks up at the new records — not from offset 0, and not skipping the ones produced while it was down. That's the committed offset doing its job.

## Step 6 — Start a *new* group from scratch

```bash
GROUP_ID=analytics-v1 python app/consumer.py
```

(on Windows PowerShell: `$env:GROUP_ID="analytics-v1"; python app/consumer.py`)

This is a fresh group. Because `auto.offset.reset=earliest` is set in [consumer.py](../../sample-project/app/consumer.py), it reads the entire backlog from offset 0. You'll see every order ever produced replay through it.

Two independent groups reading the same topic, at different positions, not affecting each other. That's the point of Kafka.

## Break it on purpose

1. **Crash mid-processing.** Add `import time; time.sleep(10)` between `process()` and `consumer.commit(msg)` in `consumer.py`. Start the consumer, produce a few records, watch one print, then `Ctrl+C` during the sleep. Restart the consumer — that record will be reprocessed. This is at-least-once delivery in action.

2. **Disable commits entirely.** Change `enable.auto.commit` to `True` and remove the manual `commit()` call. Run, produce 10 records, kill the consumer, restart. It still picks up from the last auto-committed point (every 5s by default). Now do the same but kill the consumer **immediately** after polling — and observe records get re-read because the timer hadn't ticked yet.

3. **Wrong offset reset.** Delete the group's offsets, then change `auto.offset.reset` to `latest` and restart:

   ```bash
   docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
     --group order-workers --topic orders --reset-offsets --to-latest --execute
   ```

   Start the consumer. It sits idle — old records are not re-read, and no new records exist. Start the producer. Now records flow.

## Checkpoint

1. Why does the consumer resume where it stopped, even after you killed and restarted it?
2. What does `auto.offset.reset=earliest` actually do, and when does it kick in?
3. If you use auto-commit and crash mid-processing, what's the data-loss risk?
4. You want two completely independent consumers of the same topic — one for live analytics, one for nightly batch. What's the minimum config difference between them?

You're done with the beginner tier. Return to the [tier README](../README.md) to take the checkpoint.
