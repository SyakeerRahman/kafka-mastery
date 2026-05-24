# Sample Project — Kafka KRaft + Python

A single-broker Kafka cluster (KRaft mode, no Zookeeper) plus a web UI, plus runnable Python producer/consumer code. The labs throughout this module reference this layout.

## Layout

```
sample-project/
├── docker-compose.yaml     # kafka + kafka-ui
├── requirements.txt
├── app/
│   ├── producer.py         # emits synthetic orders
│   ├── consumer.py         # consumes from "orders" with a consumer group
│   └── admin.py            # creates topics from python
└── tests/
    └── test_smoke.py       # imports work, broker reachable
```

## Quickstart

```bash
docker compose up -d
docker compose ps
```

Wait ~10 seconds for the broker to become healthy, then open the UI:

http://localhost:8080

Install Python deps (any 3.10+ interpreter):

```bash
pip install -r requirements.txt
```

Create the demo topic:

```bash
python app/admin.py create orders --partitions 3
```

Open two terminals:

```bash
# terminal 1 — consumer
python app/consumer.py

# terminal 2 — producer
python app/producer.py
```

You should see the consumer print messages as the producer emits them.

## Connecting

| From | Bootstrap servers |
|---|---|
| Your laptop (Python on host) | `localhost:9092` |
| Inside the Docker network | `kafka:29092` |

kafka-ui uses the in-network listener. The Python scripts use the host listener.

## Troubleshooting

**"Connection refused" from Python.** The broker isn't ready yet. `docker compose ps` should show `kafka` as `healthy`.

**"UNKNOWN_TOPIC_OR_PARTITION".** Auto-create is disabled. Run `python app/admin.py create <topic>`.

**Port 9092 already in use.** Another Kafka running on the host. Stop it or change the host-side port in `docker-compose.yaml`.

**Stale data after experiments.** `docker compose down -v` wipes the broker's volume so you start clean.

## Tear down

```bash
docker compose down -v
```
