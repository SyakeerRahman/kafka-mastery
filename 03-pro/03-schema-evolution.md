# 3. Schema evolution

## The one-sentence answer

Schema evolution is the discipline of **changing the shape of your records over time without breaking consumers that haven't redeployed yet** — and the rule is: respect the registry's compatibility mode, or don't ship the change.

## The mental model — who reads what

```
producer v1  ──► topic ──► consumer v1
producer v2  ──┘            consumer v2 (added later)
                            consumer v1 (still running!)
```

At any moment your topic contains records produced under v1, v2, v3 schemas. Multiple consumer versions are reading at once. The schema rules guarantee they don't crash on each other's data.

## The four registry compatibility modes

| Mode | "New schema is compatible if…" | Use when |
|---|---|---|
| `BACKWARD` (default) | New consumers can read old data | You upgrade consumers before producers |
| `FORWARD` | Old consumers can read new data | You upgrade producers before consumers |
| `FULL` | Both BACKWARD and FORWARD | You can't control rollout order |
| `NONE` | Anything | Never, except brownfield migrations |

Most teams use `BACKWARD`. You deploy the consumer (which can now read the v2 shape *and* the old v1 shape), let it catch up, then deploy the producer that emits v2.

## Safe changes under BACKWARD

In Avro terms (Protobuf and JSON-schema have analogous rules):

✅ **Add an optional field with a default.** Old data missing the field → consumer reads default.
✅ **Remove an optional field.** Old data has it; new consumer ignores it.
✅ **Widen a type:** `int` → `long`, `float` → `double`.
✅ **Add new enum symbols** (but only with the `default` annotation in Avro).
✅ **Reorder fields.** Avro reads by name, not position.

## Unsafe changes under BACKWARD

❌ **Rename a field.** Treat this as "remove old, add new" — and you need two releases.
❌ **Change a field's type narrowly.** `long` → `int` is not safe (overflow).
❌ **Remove a required field.** Old data still has it; consumer expecting it explodes.
❌ **Change semantic meaning of a field** (e.g. `amount` was cents, now dollars). The registry can't catch this. You need a new field name.

## How to rename a field (the safe way)

This is the most common schema mistake. The safe pattern is a **two-deploy migration**:

**v1:**
```json
{"name": "customer", "type": "string"}
```

**v2 — add the new name, keep the old:**
```json
{"name": "customer", "type": "string"},
{"name": "customer_id", "type": ["null", "string"], "default": null}
```

Producers populate both. Consumers read whichever they prefer. Eventually all data has both.

**v3 — once you know every consumer reads `customer_id`:**
```json
{"name": "customer_id", "type": "string"}
```

Drop `customer`. This is allowed under `BACKWARD` because removing an optional field with a default is safe.

Three deploys. Not glamorous. The alternative is calling everyone on a Saturday.

## Subject naming strategies

Schema registry stores schemas under *subjects*. Default strategy:

```
<topic>-key      schema for the key
<topic>-value    schema for the value
```

So each topic has 1–2 subjects. That means a topic can only carry one schema (and its evolutions). If you want multiple unrelated message types in one topic, you need `RecordNameStrategy` or `TopicRecordNameStrategy` — and a clear reason to give up the "one topic, one shape" simplicity.

Default rule: **one shape per topic.** Use multiple topics for multiple shapes.

## Stamping the schema in code (Avro example)

```python
from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer

schema_str = open("order.avsc").read()
schema_registry = SchemaRegistryClient({"url": "http://localhost:8081"})

avro_ser = AvroSerializer(schema_registry, schema_str)
p = SerializingProducer({
    "bootstrap.servers": "localhost:9092",
    "value.serializer": avro_ser,
})

p.produce("orders", key="cust-A", value={"order_id": "abc", "total": 9.99})
p.flush()
```

The serializer auto-registers the schema (on the first call), gets its ID, and prepends it to each message.

## Common pitfalls

- "We can rename it, no one's using that field" → someone is. Always.
- Disabling compatibility checks "temporarily" → forgetting → painful breakage three months later.
- Putting multiple unrelated event types in one topic → schema chaos.
- Forgetting that consumer caches schemas — restarts may be needed to pick up some changes.

## What's next

How to actually make Kafka go fast — what `batch.size`, `linger.ms`, `compression.type` actually do.

→ [04-performance-tuning.md](04-performance-tuning.md)
