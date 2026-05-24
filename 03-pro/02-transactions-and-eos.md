# 2. Transactions and exactly-once

## The one-sentence answer

A Kafka transaction lets a producer **atomically write to multiple partitions/topics AND commit the consumer's offset**, so that either all of it happens or none of it does — the foundation of exactly-once for consume-process-produce pipelines.

## The mental model — consume-process-produce

The classic pipeline:

```
   topic-A (input)        topic-B (output)
   ──────────              ──────────
        │                       ▲
        │   ┌──────────────┐    │
        └──►│ your service │────┘
            │  consumes    │
            │  processes   │
            │  produces    │
            └──────────────┘
                  │
                  └─► commits offset on topic-A's group
```

If your service writes to topic-B then crashes before committing the offset on topic-A, on restart you re-read the message and write to topic-B again — duplicate output. Transactions solve this.

```python
# pseudo-Python
p.begin_transaction()
for msg in batch:
    p.produce("topic-B", value=transform(msg.value()))
p.send_offsets_to_transaction(offsets_from_topic_A, group_metadata)
p.commit_transaction()
```

Either:
- The records appear in topic-B **and** the topic-A offsets advance, or
- Neither happens (transaction aborts).

## What's actually on the wire

When you commit a transaction, Kafka writes a **commit marker** to each affected partition. Consumers with `isolation.level=read_committed` skip records that don't have a commit marker yet. From their perspective, the records appear atomically.

There's also an internal topic, `__transaction_state`, that the transaction coordinator uses to track in-flight transactions.

## Read isolation

```python
Consumer({
    "isolation.level": "read_committed",   # default is read_uncommitted
})
```

`read_committed` adds a small latency (you wait for the marker) but you never see aborted-or-in-flight records. Required for EOS pipelines.

## Fencing zombies

If a transactional producer process is paused (GC, network blip), Kafka may think it's dead and let a replacement instance take over. If the original wakes up and tries to write, the broker rejects it because its **epoch** is now stale. This is "zombie fencing" and it's why `transactional.id` must be stable per instance.

```python
Producer({
    "transactional.id": f"worker-{shard_id}",  # NOT a random UUID
    "enable.idempotence": True,
})
```

If you use UUIDs, you can't survive restarts cleanly — there's nothing to fence.

## What transactions don't do

- They don't make external writes atomic. A `db.execute()` inside a Kafka transaction doesn't roll back if the Kafka commit fails.
- They don't make multiple **separate** transactions on the same producer atomic with each other.
- They don't make consumer-side reads idempotent — your downstream still needs to handle reprocessing on rebalance.

## Performance characteristics

| | Idempotent only | Transactional |
|---|---|---|
| Producer throughput | Within ~5% of non-idempotent | 10–30% slower depending on batch size |
| End-to-end latency | Same | + commit-marker round-trip |
| Broker CPU | Same | More — coordinator overhead |

For high-throughput pipelines this matters. Don't reach for transactions unless you need them.

## When to use what — decision rule

```
Do you write back to Kafka as part of consuming?
├── No (just write to a DB/API) → make sink idempotent, use at-least-once
└── Yes
    ├── Is duplicate output catastrophic?
    │   └── Yes → use transactions (EOS within Kafka)
    └── Is downstream idempotent already?
        └── Yes → at-least-once is fine, skip transactions
```

## Common pitfalls

- Random `transactional.id`s → fencing never works → zombies write duplicate output during restarts.
- Forgetting `read_committed` on the consumer → you see aborted writes.
- Mixing transactional writes with non-transactional writes from the same producer → unsupported.
- Long transactions (>15s) → broker may abort under load. Keep transactions short.

## What's next

Schema evolution at the registry level — how to add a field without breaking a downstream consumer who hasn't deployed yet.

→ [03-schema-evolution.md](03-schema-evolution.md)
