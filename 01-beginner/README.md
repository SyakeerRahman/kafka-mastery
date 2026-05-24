# Tier 1 — Beginner

You'll learn what Kafka actually is (a distributed log, not a queue), how brokers and topics and partitions fit together, how to produce and consume, and the offset model that makes consumers durable.

You'll be able to spin up a local cluster, create topics, write producers and consumers in Python, and reason about what happens when you restart things.

## Prerequisites

- You've used a terminal before.
- You can run `docker compose up`.
- Python 3.10+ on your machine, plus `pip install`. (Only for Lab 3 onward.)
- Zero Kafka experience required.

## Lessons

1. [What Kafka is](01-what-kafka-is.md)
2. [Brokers, topics, partitions](02-brokers-topics-partitions.md)
3. [Producing and consuming](03-producing-and-consuming.md)
4. [Producer acks and retries](04-producer-acks-and-retries.md)
5. [Offsets and consumer basics](05-offsets-and-consumer-basics.md)

## Labs

1. [Your first cluster](hands-on/lab-01-first-cluster.md)
2. [Keys and partitions](hands-on/lab-02-keys-and-partitions.md)
3. [Python producer and consumer](hands-on/lab-03-python-clients.md)

## Checkpoint — you're ready for Tier 2 when you can:

- [ ] Spin up the sample-project cluster and confirm it's healthy from the UI and CLI.
- [ ] Create a topic with N partitions and inspect its layout with `kafka-topics --describe`.
- [ ] Explain why "same key, same partition" matters, and what breaks if you change partition count.
- [ ] Write a Python producer with `acks=all` and `enable.idempotence=true`, and explain what each does.
- [ ] Write a Python consumer that commits offsets manually after processing.
- [ ] Inspect consumer lag with `kafka-consumer-groups --describe` and explain the numbers.

→ Next tier: [02-amateur/README.md](../02-amateur/README.md)
