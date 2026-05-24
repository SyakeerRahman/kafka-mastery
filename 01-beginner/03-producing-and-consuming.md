# 3. Producing and consuming

## The one-sentence answer

A **producer** writes records to a topic, a **consumer** reads them — and the simplest way to see this is the two CLI tools that ship with Kafka.

## The mental model

```
producer ──► topic ──► consumer
              ▲
              │
        (broker holds it)
```

A producer is a client library that connects to a broker, sends records, and waits for an acknowledgment. A consumer connects, asks "what's at offset X?", and reads forward.

## Doing it from the CLI

Assuming the topic `orders` exists from the previous lesson:

```bash
# terminal 1 — start a consumer reading from the beginning
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic orders --from-beginning
```

```bash
# terminal 2 — produce some records (type, hit Enter, repeat, Ctrl-D to end)
docker exec -it kafka kafka-console-producer \
  --bootstrap-server localhost:9092 --topic orders
> hello
> world
> {"order_id": 1}
```

Watch the consumer terminal. Lines appear as you type them.

## Now with keys

Keys decide the partition. Without keys you can't observe ordering across multiple records.

```bash
docker exec -it kafka kafka-console-producer \
  --bootstrap-server localhost:9092 --topic orders \
  --property "parse.key=true" --property "key.separator=:"
> cust-A:order 1
> cust-A:order 2
> cust-B:order 3
> cust-A:order 4
```

```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic orders --from-beginning \
  --property print.key=true \
  --property print.partition=true \
  --property print.offset=true
```

You'll see `cust-A` always lands in the same partition, `cust-B` may or may not (it's a different hash). Records with the same key arrive in the order you sent them.

## Producing from Python

The CLI is good for pokes. Real producers are code. From `sample-project/`:

```python
from confluent_kafka import Producer
import json

p = Producer({"bootstrap.servers": "localhost:9092"})
p.produce("orders", key="cust-A", value=json.dumps({"id": 1, "total": 9.99}))
p.flush()  # block until delivered
```

`flush()` is critical. The producer is async — records sit in an in-memory buffer until they're sent. If you exit before flushing, you lose data.

## Consuming from Python

```python
from confluent_kafka import Consumer

c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "demo",
    "auto.offset.reset": "earliest",  # start from offset 0 if no committed offset
})
c.subscribe(["orders"])

while True:
    msg = c.poll(1.0)
    if msg is None:
        continue
    if msg.error():
        raise RuntimeError(msg.error())
    print(msg.key(), msg.value())
```

Note: `group.id` is required. Even one consumer is "a group of one."

## Common pitfalls

- Forgetting `producer.flush()` → records silently lost on exit.
- Using `auto.offset.reset=earliest` and being surprised you re-read history each time. You only reset on **first** join with a new group; after that, committed offsets win.
- Reading from the CLI without `--from-beginning` and seeing nothing → the consumer started at "latest" by default.

## What's next

How to actually make sure your producer is reliable: acks, retries, what happens when the broker says no.

→ [04-producer-acks-and-retries.md](04-producer-acks-and-retries.md)
