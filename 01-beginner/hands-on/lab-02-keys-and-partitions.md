# Lab 2 — Keys and partitions

**Goal:** prove to yourself that "same key → same partition → ordered" is real.

**Time:** ~20 min.

**You'll practice:** producer keys, partition assignment, console consumer with partition output.

**Prereq:** Lab 1, broker still running.

---

## Step 1 — Create a topic with 3 partitions

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
  --create --topic events --partitions 3 --replication-factor 1
```

## Step 2 — Produce keyed records

```bash
docker exec -it kafka kafka-console-producer \
  --bootstrap-server localhost:9092 --topic events \
  --property "parse.key=true" --property "key.separator=:"
```

Type these lines exactly:

```
alice:login
alice:view-product
alice:add-to-cart
bob:login
bob:view-product
charlie:login
charlie:view-product
alice:purchase
bob:purchase
charlie:purchase
```

Press `Ctrl+C` to stop.

## Step 3 — Read them with partition + offset info

```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic events --from-beginning \
  --property print.key=true \
  --property print.partition=true \
  --property print.offset=true \
  --timeout-ms 5000
```

You'll see lines like:

```
Partition:1   Offset:0   alice    login
Partition:1   Offset:1   alice    view-product
Partition:1   Offset:2   alice    add-to-cart
Partition:0   Offset:0   bob      login
...
```

**Look for this:** every `alice` row is on the same partition. Every `bob` row is on the same partition. The offsets within a partition are strictly increasing.

## Step 4 — Verify ordering survives

Re-run the producer, send more `alice:` events. Then re-run the consumer. Alice's records, across both runs, all land in the same partition, with strictly increasing offsets.

## Step 5 — From Python

In the host shell:

```bash
pip install -r requirements.txt
```

Then:

```python
# save as test_keys.py inside sample-project/
from confluent_kafka import Producer

p = Producer({"bootstrap.servers": "localhost:9092"})
for i in range(5):
    p.produce("events", key="alice", value=f"py-msg-{i}")
p.flush()
```

```bash
python test_keys.py
```

Run the partition-aware consumer again. All five new records are on alice's partition.

## Break it on purpose

1. **No-key chaos.** Produce 6 keyless records:

   ```bash
   docker exec -it kafka kafka-console-producer \
     --bootstrap-server localhost:9092 --topic events
   ```

   Type `e1` through `e6`. Read with `print.partition=true`. Notice they cluster in batches per partition — not strict round-robin per record. This is the "sticky partitioner" doing micro-batching.

2. **Add partitions, watch hashing break.** Increase to 6 partitions:

   ```bash
   docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
     --alter --topic events --partitions 6
   ```

   Produce another `alice:hello-after-resize`. Where did it land? Re-check with the consumer. The new record probably went to a different partition than alice's earlier records — because the hash now mods by 6, not 3. **This is why you can't change partition counts on topics that depend on ordering.**

## Checkpoint

1. Why does `alice` always land on the same partition?
2. After running `--alter --partitions 6`, a brand new `alice` record might end up on a different partition than past `alice` records. Why?
3. You need "all events for a session in order, but parallelism across sessions". What do you set as the key?
4. If you never set a key, what ordering can you rely on?

→ Next: [lab-03-python-clients.md](lab-03-python-clients.md)
