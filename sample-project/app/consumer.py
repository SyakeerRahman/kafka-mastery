"""Consume orders from the `orders` topic as part of the `order-workers` group."""

import json
import os
import signal
import sys

from confluent_kafka import Consumer, KafkaException

BOOTSTRAP = "localhost:9092"
TOPIC = "orders"
GROUP = os.environ.get("GROUP_ID", "order-workers")


def main():
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])

    running = True
    def shutdown(*_):
        nonlocal running
        running = False
    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    print(f"consuming as group={GROUP} from topic={TOPIC} ...")
    try:
        while running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())

            order = json.loads(msg.value())
            print(
                f"p{msg.partition()}@{msg.offset()} "
                f"key={msg.key().decode()} "
                f"order={order['order_id'][:8]} "
                f"item={order['item']} qty={order['qty']}"
            )
            consumer.commit(msg, asynchronous=False)
    finally:
        consumer.close()
        sys.exit(0)


if __name__ == "__main__":
    main()
