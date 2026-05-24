# 5. Serialization and schema registry

## The one-sentence answer

Kafka stores bytes — **you choose the format (JSON, Avro, Protobuf), and a Schema Registry lets producers and consumers agree on that format and evolve it safely over time**.

## The mental model

```
producer:   record → SERIALIZE → bytes → Kafka
consumer:   Kafka → bytes → DESERIALIZE → record
```

Kafka has no opinion. Bytes in, bytes out. The contract between producer and consumer is *outside* Kafka — which is exactly the problem a Schema Registry solves.

## Your three real choices

| Format | Pros | Cons |
|---|---|---|
| **JSON** | Human-readable, every language reads it, no registry needed | Verbose, no enforced schema, type mistakes silent |
| **Avro** | Compact binary, schema-required, great evolution rules | Need a registry, harder to debug raw bytes |
| **Protobuf** | Compact, schemas in `.proto` files, code-gen for many languages | Same registry need as Avro |

Defaults:
- Internal services that already use Avro/Protobuf elsewhere → match that.
- Greenfield, mixed teams → JSON to start, migrate to Avro if you outgrow it.
- Don't use pickle, marshal, or any language-specific format. You'll regret it the first time another team needs to consume.

## How Schema Registry works (Confluent flavor)

1. Producer wants to send a record using schema `OrderV2`.
2. Producer asks the registry: "register `OrderV2` under subject `orders-value`."
3. Registry stores the schema and returns an integer ID, say `42`.
4. Producer serializes the record body, prepends a 5-byte header: magic byte `0x00` + 4 bytes for schema ID `42` + serialized payload.
5. Consumer reads the message, sees ID `42`, fetches schema `42` from the registry (cached), and deserializes.

The bytes in Kafka look like:

```
| 0x00 | 0x00 0x00 0x00 0x2A | serialized payload bytes ... |
  magic  schema ID = 42
```

## Compatibility rules

The registry enforces what schema changes are legal:

| Mode | Allowed |
|---|---|
| `BACKWARD` (default) | New consumers (using new schema) can read old data |
| `FORWARD` | Old consumers (using old schema) can read new data |
| `FULL` | Both — most restrictive |
| `NONE` | Anything goes (you turn this on only if you know what you're doing) |

Backward-compatible changes typically:
- Add an optional field with a default
- Remove an optional field
- Widen a type (`int` → `long`)

NOT backward-compatible:
- Rename a field
- Remove a required field
- Change a field's type

## JSON-only setup (no registry)

For the sample project we use plain JSON, no registry — keeps the moving parts down. In Python:

```python
import json
p.produce("orders", key="cust-A", value=json.dumps(order))
```

Consumers parse manually:

```python
order = json.loads(msg.value())
```

The downside: nothing stops a producer from sending `{"order_total": "nine dollars"}` next Tuesday. Code defensively in consumers.

## When to add a registry

You should add Schema Registry when:

- More than one team produces to the same topic.
- Consumers are written in different languages.
- You're storing this data for a long time and may evolve fields.

If it's one service emitting events for itself to consume — JSON is fine, skip the registry.

## Headers

Each Kafka record can carry headers — small key-value pairs, separate from the body. Common uses:

```python
p.produce("orders", key=k, value=v, headers=[
    ("source", b"checkout-v3"),
    ("trace-id", trace_id.encode()),
    ("schema-version", b"2"),
])
```

Use headers for metadata about the message (tracing, source, content-type), not for business data. They show up in the UI and can drive routing.

## Common pitfalls

- Using Python `pickle` for the value. Now no other language can consume.
- Hand-rolling schema versions in the payload (`{"version": 2, ...}`) — works for a quarter, then collapses under "I don't know which version this field appeared in."
- Avro without a registry. You can do it, but you've signed up for distributing schemas yourself.
- Forgetting that headers exist. They're an underused feature for tracing and routing.

## What's next

Three labs that put consumer groups, retention/compaction, and partitioning to work.

→ [hands-on/lab-01-consumer-group-rebalance.md](hands-on/lab-01-consumer-group-rebalance.md)
