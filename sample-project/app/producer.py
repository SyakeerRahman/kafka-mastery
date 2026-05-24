"""Emit synthetic order events to the `orders` topic."""

import json
import random
import time
import uuid

from confluent_kafka import Producer

BOOTSTRAP = "localhost:9092"
TOPIC = "orders"
CUSTOMERS = [f"cust-{i}" for i in range(1, 21)]
ITEMS = ["book", "pen", "lamp", "chair", "mug", "headphones"]


def delivery_report(err, msg):
    if err is not None:
        print(f"FAIL  {msg.key()} -> {err}")
    else:
        print(f"OK    {msg.key().decode()} -> {msg.topic()}[{msg.partition()}]@{msg.offset()}")


def main():
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": 50,
        "compression.type": "zstd",
    })

    try:
        while True:
            customer = random.choice(CUSTOMERS)
            order = {
                "order_id": str(uuid.uuid4()),
                "customer": customer,
                "item": random.choice(ITEMS),
                "qty": random.randint(1, 4),
                "price": round(random.uniform(2.0, 99.0), 2),
            }
            producer.produce(
                topic=TOPIC,
                key=customer,
                value=json.dumps(order),
                callback=delivery_report,
            )
            producer.poll(0)
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("\nflushing...")
    finally:
        producer.flush(10)


if __name__ == "__main__":
    main()
