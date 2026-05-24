# Kafka Cheatsheet

Grouped by what you're trying to do. Assumes the `sample-project/` cluster is running and you're `docker exec`-ing into the broker. If you've installed Kafka locally, drop the `docker exec -it kafka` prefix.

> Throughout: `BOOTSTRAP=localhost:9092` from the host, or `kafka:29092` from inside the Docker network.

## Spin it up

```bash
cd sample-project
docker compose up -d
docker compose ps
docker compose logs -f kafka
```

Open kafka-ui: http://localhost:8080

## Day-to-day: topics

```bash
# list
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --list

# create
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
  --create --topic orders --partitions 3 --replication-factor 1

# describe (partitions, leader, ISR)
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
  --describe --topic orders

# delete
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
  --delete --topic orders

# alter partitions (can only INCREASE, never decrease)
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 \
  --alter --topic orders --partitions 6
```

## Day-to-day: produce / consume from CLI

```bash
# console producer (type messages, Ctrl-D to end)
docker exec -it kafka kafka-console-producer \
  --bootstrap-server localhost:9092 --topic orders

# with keys (key:value, tab-separated)
docker exec -it kafka kafka-console-producer \
  --bootstrap-server localhost:9092 --topic orders \
  --property "parse.key=true" --property "key.separator=:"

# console consumer from the beginning
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic orders --from-beginning

# show keys, partitions, offsets
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic orders --from-beginning \
  --property print.key=true --property print.partition=true --property print.offset=true
```

## Consumer groups

```bash
# list groups
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 --list

# describe a group (lag, member assignments)
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe --group order-workers

# reset offsets (group must be inactive)
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group order-workers --topic orders --reset-offsets --to-earliest --execute

# reset to a specific offset on one partition
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group order-workers --reset-offsets --to-offset 42 \
  --topic orders:0 --execute
```

## Inspect: what's actually in a topic

```bash
# count messages in each partition (cheap-ish: low + high watermark)
docker exec -it kafka kafka-run-class kafka.tools.GetOffsetShell \
  --bootstrap-server localhost:9092 --topic orders --time -1   # latest
docker exec -it kafka kafka-run-class kafka.tools.GetOffsetShell \
  --bootstrap-server localhost:9092 --topic orders --time -2   # earliest

# dump a partition's log segment (advanced)
docker exec -it kafka kafka-dump-log \
  --files /var/lib/kafka/data/orders-0/00000000000000000000.log --print-data-log
```

## Configs

```bash
# describe topic configs
docker exec -it kafka kafka-configs --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name orders --describe

# set retention to 1 hour on a single topic
docker exec -it kafka kafka-configs --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name orders \
  --alter --add-config retention.ms=3600000

# remove an override (revert to broker default)
docker exec -it kafka kafka-configs --bootstrap-server localhost:9092 \
  --entity-type topics --entity-name orders \
  --alter --delete-config retention.ms
```

## Performance smoke tests

```bash
# producer throughput test
docker exec -it kafka kafka-producer-perf-test \
  --topic perf --num-records 100000 --record-size 200 \
  --throughput -1 --producer-props bootstrap.servers=localhost:9092 acks=all

# consumer throughput test
docker exec -it kafka kafka-consumer-perf-test \
  --bootstrap-server localhost:9092 --topic perf --messages 100000
```

## Recovery: "my consumer is stuck"

```bash
# 1. is the group actually running? are members assigned?
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe --group <group>

# 2. lag huge? offsets at zero? messages there at all?
docker exec -it kafka kafka-run-class kafka.tools.GetOffsetShell \
  --bootstrap-server localhost:9092 --topic <topic> --time -1

# 3. nuclear option: stop consumers, reset offsets, restart
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group <group> --topic <topic> --reset-offsets --to-latest --execute
```

## Recovery: "I deleted a topic and want it back"

You don't get the data back. Re-create the topic, replay from the source.

## Python: bare-minimum producer

```python
from confluent_kafka import Producer
p = Producer({"bootstrap.servers": "localhost:9092"})
p.produce("orders", key="cust-1", value='{"id": 1, "total": 9.99}')
p.flush()
```

## Python: bare-minimum consumer

```python
from confluent_kafka import Consumer
c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "order-workers",
    "auto.offset.reset": "earliest",
})
c.subscribe(["orders"])
while True:
    msg = c.poll(1.0)
    if msg and not msg.error():
        print(msg.key(), msg.value())
        c.commit(msg)
```

## Tear down

```bash
docker compose down            # keep volumes
docker compose down -v         # nuke the data too
```
