# Tier 3 — Pro

You can run a cluster, you can design topics, you can diagnose lag. Now: how Kafka behaves under the kind of pressure production puts on it — delivery semantics, transactions, schema evolution, performance tuning, monitoring, integration, and the operational patterns that keep clusters alive.

You'll be able to design and run a Kafka deployment that other teams depend on, debug incidents under pressure, and explain to a stakeholder exactly what guarantees you do and don't provide.

## Prerequisites

- Amateur tier complete (or equivalent experience).
- You can describe a consumer group from memory and reason about lag.
- Comfortable reading and writing Python producers/consumers.
- Some experience operating a distributed system in production (any system — the patterns transfer).

## Lessons

1. [Delivery semantics](01-delivery-semantics.md)
2. [Transactions and exactly-once](02-transactions-and-eos.md)
3. [Schema evolution](03-schema-evolution.md)
4. [Performance tuning](04-performance-tuning.md)
5. [Monitoring and operations](05-monitoring-and-operations.md)
6. [Kafka Connect](06-kafka-connect.md)
7. [Production patterns](07-production-patterns.md)

## Labs

1. [Exactly-once between Kafka topics](hands-on/lab-01-exactly-once.md)
2. [Measure and tune throughput](hands-on/lab-02-performance-tuning.md)
3. [Operations runbook drill](hands-on/lab-03-ops-runbook.md)

## Checkpoint — you're production-ready when you can:

- [ ] Articulate the difference between at-most-once, at-least-once, and exactly-once, and pick which one a given pipeline needs.
- [ ] Configure a transactional producer correctly (`transactional.id`, `read_committed`) and explain zombie fencing.
- [ ] Plan a backward-compatible schema change, including a rename across multiple deploys.
- [ ] Measure producer throughput, identify the bottleneck, and tune `linger.ms`/`batch.size`/`compression.type` with numbers.
- [ ] Name the five alerts you'd set up first, and what each indicates.
- [ ] Pick between writing custom code vs running Kafka Connect for a given source/sink.
- [ ] Walk a teammate through a consumer-lag incident, including the three legitimate responses and how to choose.
- [ ] Explain why deleting a production topic is unrecoverable from Kafka alone, and what mitigations to put in place.

You're done. Use the [cheatsheet](../cheatsheet.md) and [glossary](../glossary.md) as ongoing references.
