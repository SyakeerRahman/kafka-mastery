# 1. Delivery semantics

## The one-sentence answer

There are three theoretical guarantees — **at-most-once, at-least-once, exactly-once** — and which one you actually get is determined by how the producer is configured, how the consumer commits, and whether everything is wrapped in a Kafka transaction.

## The mental model

For each record, what could go wrong?

```
producer ──► broker ──► consumer ──► your sink (DB, API, etc)
   │            │           │            │
   x can fail   x can       x can fail   x can fail
   on retry     dedupe      between      mid-write
                            poll &
                            commit
```

The end-to-end guarantee is the product of three independent decisions.

## At-most-once

Each record is delivered zero or one times. To get this:

- Producer can use any `acks`; if it errors, you give up (no retry).
- Consumer commits the offset **before** processing.

```python
# at-most-once consumer
msg = c.poll(1.0)
c.commit(msg)         # commit first
process(msg)          # then process — if this crashes, we move on next start
```

Use case: high-volume telemetry where missing a record is fine but reprocessing would corrupt counters.

## At-least-once

Every record is delivered, but some may be delivered more than once. This is the default and right answer most of the time.

- Producer: `acks=all`, `enable.idempotence=true`, retry on retryable errors.
- Consumer commits offset **after** processing.

```python
msg = c.poll(1.0)
process(msg)          # do the work
c.commit(msg)         # then commit; if we crash between, we re-do on restart
```

Your processing must be **idempotent** — running it twice for the same record produces the same final state. This is on you, not Kafka.

## Exactly-once

Each record's effect on downstream state is applied exactly once. Requires three pieces to all be true:

1. **Idempotent producer** — `enable.idempotence=true`. Producer assigns a sequence number to each record so the broker can detect and drop duplicates from retries.
2. **Transactions** — Producer wraps writes (to one or more topics) in a transaction, and commits the consumer's offset to `__consumer_offsets` *inside that same transaction*.
3. **Read-committed consumer** — `isolation.level=read_committed` so it only sees committed-transaction records.

This works **within Kafka** (consume-from-A, write-to-B, commit-offset-on-A — all atomic). For an external sink (a database, an API), Kafka exactly-once doesn't help — you need idempotent writes downstream too.

## The diagram

```
+------------------+   transactional   +-------------------+
|  consumer (eos)  |───────────────────► writes to topic B │
|  reads topic A   │                    │ + offset commit  │
|  commits offsets │                    │ on topic A       │
+------------------+    ATOMIC ─────────► both succeed or  │
                                        │ neither does     │
                                        +-------------------+
```

## Idempotent producer in code

```python
Producer({
    "bootstrap.servers": "localhost:9092",
    "enable.idempotence": True,    # this is the magic
    "acks": "all",
    "retries": 2147483647,
})
```

The producer attaches a `producer ID + epoch + sequence number` to every record. The broker tracks the highest sequence number seen per (producer, partition) and rejects duplicates. Cost: a small per-record overhead. Practically free, on by default in modern clients.

## Transactional producer in code

```python
p = Producer({
    "bootstrap.servers": "localhost:9092",
    "enable.idempotence": True,
    "transactional.id": "txn-pipeline-1",  # MUST be stable per producer instance
})
p.init_transactions()

p.begin_transaction()
p.produce("topic-B", key=k, value=v)
p.send_offsets_to_transaction([...], consumer_group_metadata)
p.commit_transaction()  # or abort_transaction()
```

`transactional.id` must be stable — if two processes use the same ID, the first is fenced off. This is intentional: it's how Kafka prevents zombie producers.

## When to actually reach for EOS

Most teams should:
1. Start with **at-least-once + idempotent downstream**.
2. Only move to transactions if (1) is impossible (e.g. you must produce derived events as part of consuming, and you can't make the downstream idempotent).

EOS within Kafka adds overhead (transaction markers in topics, longer rebalance pauses, end-to-end latency). Use when needed, not by default.

## Common pitfalls

- "Exactly-once" because the docs say so, but the sink is a non-idempotent REST call → it's at-least-once with extra steps and extra latency.
- Reusing the same `transactional.id` across instances → producers fence each other off constantly.
- Reading from a transactional topic with `isolation.level=read_uncommitted` (the default) → you see aborted records too.
- Treating idempotence as a substitute for `acks=all`. It isn't.

## What's next

The mechanics of transactions in real workflows.

→ [02-transactions-and-eos.md](02-transactions-and-eos.md)
