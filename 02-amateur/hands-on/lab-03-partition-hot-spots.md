# Lab 3 — Create and fix a partition hot-spot

**Goal:** intentionally skew traffic to one key, observe the consequence, then re-key your way out of it.

**Time:** ~30 min.

**You'll practice:** key selection, lag inspection, composite keys, repartitioning trade-offs.

**Prereq:** Beginner labs done. Sample-project cluster running.

---

## Step 1 — Fresh topic, 6 partitions

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
  --create --topic events-skewed --partitions 6 --replication-factor 1
```

## Step 2 — Write a hot-key producer

Save as `sample-project/hot_producer.py`:

```python
import json, random, time
from confluent_kafka import Producer

p = Producer({"bootstrap.servers": "localhost:9092"})

CUSTOMERS = [f"cust-{i}" for i in range(20)]

while True:
    # 80% of traffic goes to one customer
    customer = "cust-1" if random.random() < 0.8 else random.choice(CUSTOMERS)
    p.produce("events-skewed", key=customer,
              value=json.dumps({"customer": customer, "ts": time.time()}))
    p.poll(0)
    time.sleep(0.01)
```

Run it:

```bash
python hot_producer.py
```

## Step 3 — Start 6 consumers

In 6 terminals (or one terminal with `&` if you're on bash):

```bash
GROUP_ID=hot-workers python app/consumer.py
```

(PowerShell: `$env:GROUP_ID="hot-workers"; python app/consumer.py`)

## Step 4 — Observe the damage

```bash
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe --group hot-workers
```

You'll see lag concentrated on one partition. One consumer is busy; the others print rarely. This is the hot-key symptom.

## Step 5 — Confirm it's a key problem, not a load problem

Stop the producer. Restart it with **random keys instead of customer**:

```python
p.produce("events-skewed", key=str(random.random()), value=...)
```

Re-describe. Lag is now even across partitions — no individual is overwhelmed. So the cluster *can* handle the load; the original distribution couldn't.

## Step 6 — Fix it properly with a composite key

You wanted per-customer ordering, but cust-1 is too hot. Use a composite key:

```python
sub = random.randint(0, 7)
key = f"{customer}:{sub}"
p.produce("events-skewed", key=key, value=...)
```

Per-customer ordering is now relaxed to per-(customer, sub-bucket). For most use cases this is acceptable. Re-describe — lag is much more even.

## Step 7 — Verify the cost: ordering relaxed

In the consumer terminals, look for `cust-1` records. They now appear across multiple partitions. Records sharing the same `cust-1:3` key still arrive in order. Records across sub-buckets do not.

## Break it on purpose

1. **Increase partitions on a hot topic.** Run with the original hot producer, partition count 6. Bump to 12:

   ```bash
   docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
     --alter --topic events-skewed --partitions 12
   ```

   Re-describe. Does the lag get more even? No — `cust-1` still goes to one partition, just a different one. **More partitions never fixes a hot key.**

2. **Forget to set a key.** Comment out the `key=` argument entirely. Watch consumers — they now process at perfectly even rates. But if you needed per-customer ordering, you don't have it any more.

3. **Skew at the consumer.** Add `time.sleep(0.5)` to one consumer's processing loop only. Its lag climbs even though the partition load is balanced. The bottleneck moved from key distribution to consumer throughput.

## Checkpoint

1. Why does adding partitions not solve a hot-key problem?
2. What's the trade-off when you switch from `key=customer` to `key=f"{customer}:{bucket}"`?
3. You see lag of 50K on partition 3, lag of 0 on the others. Same topic, same consumer count. What's the most likely cause?
4. Per-customer events must be strictly ordered, but two customers (1% of users) produce 95% of traffic. How do you handle them differently from everyone else?

You're done with the amateur tier. Return to the [tier README](../README.md) to take the checkpoint.
