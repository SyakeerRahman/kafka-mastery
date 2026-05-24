# Lab 2 — Measure and tune throughput

**Goal:** baseline producer throughput, then improve it by 5–10x with batching and compression — and prove it with numbers, not guesses.

**Time:** ~45 min.

**You'll practice:** `kafka-producer-perf-test`, `linger.ms`, `batch.size`, `compression.type`, reading latency percentiles.

**Prereq:** Pro tier lesson 4. Sample-project cluster running.

---

## Step 1 — Create a perf topic

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
  --create --topic perf --partitions 6 --replication-factor 1
```

## Step 2 — Baseline (defaults, no tuning)

```bash
docker exec -it kafka kafka-producer-perf-test \
  --topic perf \
  --num-records 200000 \
  --record-size 1000 \
  --throughput -1 \
  --producer-props bootstrap.servers=localhost:9092 acks=all
```

You'll see something like:

```
200000 records sent, 32145.232 records/sec (30.66 MB/sec)
3.45 ms avg latency, 312.0 ms max latency
50th=2, 95th=12, 99th=45, 99.9th=180
```

Write your numbers down. This is your baseline.

## Step 3 — Add linger

```bash
docker exec -it kafka kafka-producer-perf-test \
  --topic perf \
  --num-records 200000 \
  --record-size 1000 \
  --throughput -1 \
  --producer-props bootstrap.servers=localhost:9092 acks=all \
                   linger.ms=20
```

You should see records/sec roughly double. Latency went up a little because of the wait. That's the trade.

## Step 4 — Add batching

```bash
docker exec -it kafka kafka-producer-perf-test \
  --topic perf \
  --num-records 200000 \
  --record-size 1000 \
  --throughput -1 \
  --producer-props bootstrap.servers=localhost:9092 acks=all \
                   linger.ms=20 batch.size=131072
```

Another bump. The producer is now sending fewer, bigger requests.

## Step 5 — Add compression

```bash
docker exec -it kafka kafka-producer-perf-test \
  --topic perf \
  --num-records 200000 \
  --record-size 1000 \
  --throughput -1 \
  --producer-props bootstrap.servers=localhost:9092 acks=all \
                   linger.ms=20 batch.size=131072 \
                   compression.type=zstd
```

Records/sec may go up further (less network), or stay roughly the same on a local Docker setup where the network is essentially free. On a real cluster compression is huge.

## Step 6 — Try the wrong choices

Crank `linger.ms` to 1000:

```bash
docker exec -it kafka kafka-producer-perf-test \
  --topic perf \
  --num-records 200000 \
  --record-size 1000 \
  --throughput -1 \
  --producer-props bootstrap.servers=localhost:9092 acks=all \
                   linger.ms=1000 batch.size=131072
```

Throughput barely improves; max latency explodes. There's a knee in the curve. Find yours.

Try `compression.type=gzip` vs `zstd`. On the host, watch CPU during the run. gzip uses notably more.

## Step 7 — Consumer-side throughput

```bash
docker exec -it kafka kafka-consumer-perf-test \
  --bootstrap-server localhost:9092 \
  --topic perf \
  --messages 200000 \
  --group perf-test
```

Now try with bigger fetches:

```bash
docker exec -it kafka kafka-consumer-perf-test \
  --bootstrap-server localhost:9092 \
  --topic perf \
  --messages 200000 \
  --group perf-test-2 \
  --consumer-props fetch.min.bytes=102400 fetch.max.wait.ms=200
```

Smaller, more numerous fetches are slower. Bigger but bounded fetches win.

## Step 8 — Build a results table

Fill in the row:

| Setting | records/sec | p99 latency | Notes |
|---|---|---|---|
| Defaults | | | |
| linger=20 | | | |
| linger=20, batch=128K | | | |
| linger=20, batch=128K, zstd | | | |
| linger=1000, batch=128K | | | |

Save this somewhere. Next time someone says "we should crank batch.size to 10MB", show them the table.

## Break it on purpose

1. **`acks=0`.** Re-run the baseline with `acks=0`. Faster, with hidden data loss risk on any broker hiccup. Compare to `acks=all + linger=20 + compression=zstd` — usually similar throughput without the risk.

2. **Tiny `batch.size`.** Set `batch.size=512`. Records/sec falls off a cliff. The producer can barely batch anything.

3. **Producer with 1 partition target.** Recreate the topic with 1 partition. Re-run the tuned producer. Throughput much lower — partition is the unit of parallelism.

## Checkpoint

1. Which single setting gave you the biggest throughput improvement, and why?
2. What's the latency cost of `linger.ms=20`?
3. Why does `acks=0` improve throughput, and why is the win usually not worth it?
4. You want max throughput AND low latency. Can you have both? Where's the trade-off?

→ Next: [lab-03-ops-runbook.md](lab-03-ops-runbook.md)
