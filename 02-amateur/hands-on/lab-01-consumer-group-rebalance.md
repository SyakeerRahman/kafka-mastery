# Lab 1 — Watch a rebalance happen

**Goal:** see partition assignment change in real time as consumers join and leave the group.

**Time:** ~30 min.

**You'll practice:** consumer groups, `--describe`, rebalancing, `cooperative-sticky` assignor.

**Prereq:** Beginner tier done. Sample project's `orders` topic exists with 3+ partitions.

---

## Step 1 — Bump the partition count if needed

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
  --describe --topic orders
```

If you see fewer than 6 partitions, bump it:

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
  --alter --topic orders --partitions 6
```

## Step 2 — Start the producer

```bash
cd sample-project
python app/producer.py
```

Let it run in the background.

## Step 3 — Start consumer #1

Second terminal:

```bash
python app/consumer.py
```

Third terminal — watch group state:

```bash
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe --group order-workers
```

You should see one consumer owning all 6 partitions.

## Step 4 — Add a second consumer

Fourth terminal:

```bash
python app/consumer.py
```

Re-run the `--describe` command. Partitions are now split — 3 to each consumer. Both terminals print records.

## Step 5 — Add a third, watch it split again

Fifth terminal:

```bash
python app/consumer.py
```

Describe again. Each consumer should own 2 partitions.

## Step 6 — Kill one

`Ctrl+C` the third consumer. Wait ~10 seconds for the broker to notice the missing heartbeat. Re-describe. Its partitions get redistributed to the remaining two.

## Step 7 — Try to add more consumers than partitions

Start a 7th consumer (after killing the ones from earlier you can add 3 more):

```bash
python app/consumer.py
```

Describe. You'll see consumers with **no partitions assigned**. They're alive but idle. **More consumers than partitions = wasted instances.**

## Step 8 — Enable cooperative-sticky

Edit [consumer.py](../../sample-project/app/consumer.py) and add:

```python
"partition.assignment.strategy": "cooperative-sticky",
```

Restart every consumer in the group (they must all agree on the strategy). Now when one joins or leaves, the others mostly keep their partitions — only the truly affected ones move.

## Break it on purpose

1. **Long processing.** Add `import time; time.sleep(60)` after each `process()` call. Reduce `max.poll.interval.ms` to something short:

   ```python
   "max.poll.interval.ms": 10000,  # 10s
   ```

   Restart. Within 10 seconds the broker will boot it out and rebalance. Watch the log — you'll see `MaxPollExceededException` (or equivalent).

2. **Hot key.** Change [producer.py](../../sample-project/app/producer.py) so 80% of records use `key="cust-1"`. Run it for 30 seconds. Describe the group. One partition has all the lag.

3. **Subscribe to a non-existent topic.** Change `subscribe(["does-not-exist"])`. The consumer joins the group but has no partitions. Describe — you'll see the consumer present, no partitions, no progress.

## Checkpoint

1. Why does the 7th consumer sit idle in a 6-partition topic?
2. What's the difference between the default `range` assignor and `cooperative-sticky`?
3. What two settings can cause the broker to consider a consumer dead?
4. Your group has 4 consumers, 4 partitions, perfectly assigned. One consumer's lag balloons. What two things would you check first?

→ Next: [lab-02-retention-and-compaction.md](lab-02-retention-and-compaction.md)
