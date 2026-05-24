# Glossary

Plain English. One definition per term.

**acks** — Producer setting controlling how many brokers must confirm a write before the producer considers it successful. `acks=0` = fire-and-forget, `acks=1` = leader confirms, `acks=all` = leader plus all in-sync replicas.

**At-least-once delivery** — Every message is delivered, but some may be delivered more than once. The default when consumers commit offsets *after* processing.

**At-most-once delivery** — Every message is delivered zero or one times. Happens when consumers commit offsets *before* processing.

**Broker** — A single Kafka server. A "cluster" is a set of brokers.

**Compaction** — A retention mode where Kafka keeps only the latest message for each key, instead of expiring by time. Used for "current state" topics.

**Consumer** — A client that reads messages from topics.

**Consumer group** — A set of consumers that share the work of reading a topic. Each partition is read by exactly one consumer in the group.

**Consumer lag** — How far behind a consumer is. Specifically: `latest offset` minus `committed offset`, per partition.

**Controller** — The broker responsible for cluster metadata: leader election, topic creation, partition reassignment. In KRaft mode the controller is built into the brokers (no Zookeeper).

**Exactly-once semantics (EOS)** — Each message has its effect applied to downstream state exactly once. Requires idempotent producer + transactions + a transactional consumer.

**Idempotent producer** — A producer that won't write the same record twice even if it retries. Enabled by setting `enable.idempotence=true`.

**In-sync replica (ISR)** — A follower replica that's caught up to the leader within `replica.lag.time.max.ms`. Only ISRs can be elected leader.

**KRaft** — Kafka's built-in consensus protocol that replaces Zookeeper. Default in Kafka 3.5+.

**Key** — Optional bytes attached to a message. Determines which partition the message goes to (same key → same partition).

**Leader** — The broker that owns reads and writes for a partition. Followers replicate from the leader.

**Log** — The on-disk file for a partition. Append-only, sequential. The "log" in "Kafka is a distributed commit log."

**Message / record** — One unit of data in a topic: key (optional) + value + headers (optional) + timestamp.

**Offset** — A monotonically increasing integer that uniquely identifies a record within a partition.

**Partition** — A topic is split into N partitions. Each partition is an ordered, immutable log. Partitions are the unit of parallelism.

**Producer** — A client that writes messages to topics.

**Rebalance** — When consumers join or leave a group, partitions are reassigned. During a rebalance, no consumption happens.

**Replication factor** — How many copies of each partition exist across brokers. RF=3 = one leader plus two followers.

**Retention** — How long Kafka keeps messages before deleting them. Default 7 days. Set per topic via `retention.ms` or `retention.bytes`.

**Schema Registry** — A separate service that stores Avro/Protobuf/JSON schemas and assigns them IDs. Producers attach the schema ID to each message; consumers fetch the schema by ID.

**Tombstone** — A message with a null value in a compacted topic. Tells Kafka to delete the key entirely.

**Topic** — A named stream of messages. The unit you produce to and consume from.

**Transaction** — A set of writes (and offset commits) that succeed or fail atomically. Required for exactly-once.

**Watermark** — `low watermark` is the earliest offset still on disk; `high watermark` is the next offset to be written.

**Zookeeper** — The old coordination service Kafka used before KRaft. You will only see it in older deployments.
