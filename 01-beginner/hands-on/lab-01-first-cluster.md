# Lab 1 — Your first cluster

**Goal:** spin up Kafka locally, create a topic, send and read messages with the CLI.

**Time:** ~25 min.

**You'll practice:** docker compose, `kafka-topics`, `kafka-console-producer`, `kafka-console-consumer`, kafka-ui.

**Prereq:** Docker installed.

---

## Step 1 — Spin up the broker

From the repo root:

```bash
cd sample-project
docker compose up -d
docker compose ps
```

Wait until the `kafka` service shows `(healthy)`. About 10 seconds.

Open kafka-ui: http://localhost:8080. You should see a cluster called "local" with zero topics.

## Step 2 — Create your first topic

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
  --create --topic greetings --partitions 1 --replication-factor 1
```

Verify both ways — in the UI it shows up under Topics, or:

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --list
```

## Step 3 — Produce some messages

```bash
docker exec -it kafka kafka-console-producer \
  --bootstrap-server localhost:9092 --topic greetings
```

Type three lines and press Enter after each:

```
hello kafka
this is my first record
i'm a producer
```

Press `Ctrl+C` to stop.

## Step 4 — Read them back

```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic greetings --from-beginning
```

You should see all three lines. Press `Ctrl+C` to stop.

Now run it **without** `--from-beginning`. You'll see nothing. That's because the consumer's default starting point is "latest" — it only reads records that arrive after it starts.

## Step 5 — Produce while consuming

Open two terminals. In one:

```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic greetings
```

In the other:

```bash
docker exec -it kafka kafka-console-producer \
  --bootstrap-server localhost:9092 --topic greetings
```

Type lines in the producer terminal. Watch them appear in the consumer terminal in real time.

## Break it on purpose

1. Try to produce to a topic that doesn't exist:

   ```bash
   docker exec -it kafka kafka-console-producer \
     --bootstrap-server localhost:9092 --topic does-not-exist
   ```

   Type a message. Observe the error in the producer output. Auto-create is disabled in the sample cluster (a sensible production default).

2. Create a topic with **3 partitions**:

   ```bash
   docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
     --create --topic shouts --partitions 3 --replication-factor 1
   ```

3. Produce 10 records without keys, then describe the topic with offsets:

   ```bash
   docker exec -it kafka kafka-run-class kafka.tools.GetOffsetShell \
     --bootstrap-server localhost:9092 --topic shouts --time -1
   ```

   You'll see three lines, one per partition, with their counts. Notice the records did *not* land evenly — without a key, the producer round-robins per *batch*, not per record.

## Checkpoint

1. What does `--from-beginning` change in the console consumer?
2. Why did producing to `does-not-exist` fail? What setting controls that?
3. If you have 3 partitions and produce 10 keyless messages, why aren't they evenly split?
4. Where does Kafka persist the records you produced — and what happens to them if you `docker compose down -v`?

→ Next: [lab-02-keys-and-partitions.md](lab-02-keys-and-partitions.md)
