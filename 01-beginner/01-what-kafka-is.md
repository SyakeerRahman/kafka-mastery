# 1. What Kafka is

## The one-sentence answer

Kafka is a **distributed, append-only log** that lets many producers write records and many consumers read them — at different speeds, from different starting points, without anyone blocking anyone else.

## The mental model

Forget "message queue" for a minute. Think of a notebook that you can only append to:

```
topic "orders" (one partition):

offset  0: {customer: A, total: 9.99}
offset  1: {customer: B, total: 3.50}
offset  2: {customer: A, total: 12.00}
offset  3: {customer: C, total: 1.20}
        ^
        latest
```

- Producers write to the end.
- Consumers read at their own pace, tracking a single number: **the offset they've read up to**.
- The notebook keeps records for a while (default 7 days), then truncates from the front.

That's the entire core idea. Everything else — partitions, consumer groups, replication — is scaffolding around making this idea work at scale and survive failure.

## Why this shape matters

| Traditional queue (RabbitMQ-style) | Kafka log |
|---|---|
| Consumer reads → message is gone | Consumer reads → message stays |
| Hard to add new consumers later | Add new consumer, start from offset 0 |
| One slow consumer can back up the queue | Consumers don't affect each other |
| State lives in the broker | State (offsets) lives with the consumer |

The trade-off: Kafka is heavier to operate and you must think in *streams*, not *jobs*.

## Who uses Kafka and for what

- **Event streams from web/mobile apps** → analytics + warehouse
- **Database change capture** (Debezium) → replicate data between systems
- **Microservice events** → decouple services that would otherwise call each other directly
- **Logs and metrics** → ship from edge to central storage
- **Real-time features** → fraud detection, recommendations, dashboards

If your only need is "task queue with retries", use RabbitMQ or Redis. Kafka is overkill.

## Common pitfalls

- Treating Kafka as a database. It's not. Don't query it like one.
- Treating Kafka as a queue where messages "get consumed and disappear". They don't — they're just records you've read past.
- Expecting global ordering across a topic. Order is only guaranteed *within a partition*.

## What's next

Now the architecture: brokers, topics, partitions. The vocabulary you'll see in every Kafka discussion.

→ [02-brokers-topics-partitions.md](02-brokers-topics-partitions.md)
