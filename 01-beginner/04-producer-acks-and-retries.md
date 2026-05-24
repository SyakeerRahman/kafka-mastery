# 4. Producer acks and retries

## The one-sentence answer

`acks` decides **how many brokers must confirm a write before the producer calls it done** — and it's the single most important knob for "did my data get there?"

## The mental model

When you call `producer.produce(...)`, the record:

```
1. lands in the producer's local buffer
2. is batched and sent to the partition's leader broker
3. is replicated to follower brokers (if RF > 1)
4. broker(s) send back an ack to the producer
5. producer's delivery callback fires
```

`acks` controls step 4 — how many acknowledgments you wait for.

## The three settings

| `acks` | Who must confirm | Loss risk | Throughput |
|---|---|---|---|
| `0` | Nobody — fire and forget | High. Broker crash = data gone. | Highest |
| `1` | Just the leader | Medium. Leader can crash before replication. | High |
| `all` | Leader + all in-sync replicas | Lowest. Survives broker loss. | Slightly lower |

Production default: **`acks=all`**. Anything else is an optimization you should be able to justify.

```python
Producer({
    "bootstrap.servers": "localhost:9092",
    "acks": "all",
})
```

## What about retries?

If the broker returns a retryable error (leader election in progress, broker busy), the producer retries automatically. Two settings matter:

```python
Producer({
    "acks": "all",
    "retries": 2147483647,           # default in recent versions: effectively forever
    "delivery.timeout.ms": 120000,   # but give up after 2 minutes total
    "enable.idempotence": True,      # this is the important one
})
```

**`enable.idempotence=true`** means: if a retry causes a duplicate write at the broker, the broker detects and drops it. Without idempotence, a retry can write the same record twice.

In recent client versions, `enable.idempotence` is on by default. Verify in your config; never turn it off without a reason.

## Delivery callbacks

The producer is async. You don't know if a record was accepted until the callback fires:

```python
def report(err, msg):
    if err:
        print(f"FAIL {msg.key()}: {err}")
    else:
        print(f"OK {msg.topic()}[{msg.partition()}]@{msg.offset()}")

p.produce("orders", key="cust-A", value="hi", callback=report)
p.poll(0)        # process pending callbacks
p.flush()        # block until all pending records are done
```

If you don't call `poll()` or `flush()`, callbacks never fire and you have no idea what happened.

## Where this bites you

A common bug: code looks like

```python
for order in orders:
    p.produce("orders", key=order.id, value=json.dumps(order))
# done!
```

There's no `flush()`. The script exits, the buffer is discarded, you lose records. The producer logs nothing because the callbacks never ran. Always end with `flush()`.

## Common pitfalls

- `acks=1` "for speed" → silent data loss on broker failover.
- Disabling idempotence to "simplify" → duplicate writes on retry.
- Forgetting `flush()` at program exit → data lost from the local buffer.
- Treating producer errors as fatal when they're often retryable. Let the client retry.

## What's next

What `auto.offset.reset` actually does, and what happens when a brand new consumer joins a topic.

→ [05-offsets-and-consumer-basics.md](05-offsets-and-consumer-basics.md)
