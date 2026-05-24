# Kafka Mastery

From zero to **running a Kafka cluster, writing producers and consumers, and reasoning about partitions, consumer groups, and delivery guarantees** — without hand-waving.

This is a hands-on module. Every lesson has a runnable lab. Every lab has a "break it on purpose" step so you learn what failure actually looks like.

## Who it's for

| Tier | Who | Time |
|---|---|---|
| [01-beginner](01-beginner/README.md) | You've never run Kafka. You know what a message queue *roughly* is. | ~4 hours |
| [02-amateur](02-amateur/README.md) | You've produced and consumed. Now you want partitions, groups, offsets to click. | ~6 hours |
| [03-pro](03-pro/README.md) | You want exactly-once, transactions, schemas, performance tuning, and operations. | ~10 hours |

## The roadmap

```
                                            +------------------+
                                            |  03-pro          |
                                            |  exactly-once    |
                                            |  transactions    |
                                            |  schema registry |
                                            |  perf + ops      |
                                            +--------^---------+
                                                     |
                              +------------------+   |
                              |  02-amateur      |   |
                              |  partitions      |---+
                              |  consumer groups |
                              |  offsets         |
                              |  retention       |
                              +--------^---------+
                                       |
   +------------------+                |
   |  01-beginner     |                |
   |  topics          |----------------+
   |  produce/consume |
   |  brokers + CLI   |
   +------------------+
```

## What you'll have at the end

- A working local Kafka cluster (KRaft mode, no Zookeeper) you can spin up with one command.
- Python producer and consumer code you wrote yourself, that you understand line by line.
- Mental models for the things people get wrong: partition assignment, rebalances, "at-least-once vs exactly-once", `acks` vs `min.insync.replicas`, why your consumer is "stuck".
- A cheatsheet of CLI commands grouped by what you're trying to do.

## How to use this module

1. **Start here:** [01-beginner/README.md](01-beginner/README.md).
2. Read the lessons in order. Each one is short.
3. **Do every lab.** Reading Kafka without running it is a waste of time.
4. Don't skip the **"Break it on purpose"** section in each lab. That's where the learning happens.
5. When you can pass the tier checkpoint, move up.

## The sample project

[sample-project/](sample-project/README.md) — Kafka KRaft + kafka-ui + Python producer/consumer in Docker Compose. Most labs reference it. Spin it up once and leave it running:

```bash
cd sample-project
docker compose up -d
```

Open the UI at http://localhost:8080.

## Quick links

- [cheatsheet.md](cheatsheet.md) — commands grouped by intent
- [glossary.md](glossary.md) — every term in plain English
- [sample-project/](sample-project/) — the runnable cluster

→ Start: [01-beginner/README.md](01-beginner/README.md)
