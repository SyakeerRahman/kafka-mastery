# Lab 2 — Retention and compaction

**Goal:** see records age out, then watch a compacted topic collapse duplicate keys.

**Time:** ~30 min.

**You'll practice:** `kafka-configs`, retention, compaction, tombstones.

**Prereq:** Sample-project cluster running.

---

## Step 1 — Create a topic with a short retention

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
  --create --topic temp-events --partitions 1 --replication-factor 1 \
  --config retention.ms=60000 --config segment.ms=10000
```

`retention.ms=60000` → records older than 60s are eligible for deletion. `segment.ms=10000` → roll a new segment every 10s so old data actually becomes deletable quickly.

## Step 2 — Produce 10 records

```bash
docker exec -it kafka kafka-console-producer \
  --bootstrap-server localhost:9092 --topic temp-events
```

Type `m1` through `m10`, then `Ctrl+C`.

## Step 3 — Verify they're there

```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic temp-events \
  --from-beginning --timeout-ms 5000
```

All 10 print.

## Step 4 — Wait ~90 seconds, then read again

```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic temp-events \
  --from-beginning --timeout-ms 5000
```

They should be gone or partially gone. The watermarks:

```bash
docker exec -it kafka kafka-run-class kafka.tools.GetOffsetShell \
  --bootstrap-server localhost:9092 --topic temp-events --time -2   # earliest
docker exec -it kafka kafka-run-class kafka.tools.GetOffsetShell \
  --bootstrap-server localhost:9092 --topic temp-events --time -1   # latest
```

If `earliest` is no longer `0`, the head has been deleted. The "log" is still there; the front got truncated.

## Step 5 — Now a compacted topic

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
  --create --topic user-state --partitions 1 --replication-factor 1 \
  --config cleanup.policy=compact \
  --config segment.ms=5000 \
  --config min.cleanable.dirty.ratio=0.01 \
  --config delete.retention.ms=10000
```

## Step 6 — Produce updates for the same keys

```bash
docker exec -it kafka kafka-console-producer \
  --bootstrap-server localhost:9092 --topic user-state \
  --property "parse.key=true" --property "key.separator=:"
```

Type:

```
alice:credits=5
bob:credits=10
alice:credits=7
charlie:credits=3
alice:credits=12
bob:credits=20
```

`Ctrl+C`.

## Step 7 — Force a segment roll, then read

Produce one more record to push the active segment over:

```bash
docker exec -it kafka kafka-console-producer \
  --bootstrap-server localhost:9092 --topic user-state \
  --property "parse.key=true" --property "key.separator=:"
> david:credits=1
```

`Ctrl+C`, wait ~30s for compaction to run on the closed segments, then:

```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic user-state \
  --from-beginning --timeout-ms 5000 \
  --property print.key=true
```

You should see only the **latest** value per key:

```
alice    credits=12
bob      credits=20
charlie  credits=3
david    credits=1
```

If you still see duplicates, wait a bit longer and re-run. Compaction is background work.

## Step 8 — Delete a key via tombstone

```bash
docker exec -it kafka kafka-console-producer \
  --bootstrap-server localhost:9092 --topic user-state \
  --property "parse.key=true" --property "key.separator=:" \
  --property "null.marker=NULL"
> charlie:NULL
```

`Ctrl+C`. Wait a bit, then read again. `charlie` is gone.

## Break it on purpose

1. **Compact + keyless = useless.** Produce records to `user-state` without keys. They never get compacted (each null-key record is treated independently). Re-read with `print.key=true` and you'll see all of them lingering.

2. **Aggressive retention, surprising data loss.** Set `retention.ms=1000` on `temp-events`, produce 5 records fast, then immediately try to read them. Some are already gone.

3. **Try to delete a topic and recover it.** Delete `user-state`. Recreate with the same name. Re-read with `--from-beginning`. Empty — the data is not recoverable.

## Checkpoint

1. Why might records still appear in a "deleted" partition for a while after `retention.ms` expires?
2. What does compaction guarantee, and what does it NOT guarantee about the head of the log?
3. Why do tombstones have their own retention (`delete.retention.ms`) separate from regular retention?
4. You set `cleanup.policy=compact,delete` together. What does that combination give you?

→ Next: [lab-03-partition-hot-spots.md](lab-03-partition-hot-spots.md)
