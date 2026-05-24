# 7. Production patterns

## The one-sentence answer

A production Kafka cluster needs **authentication, authorization, encryption, multi-AZ replication, monitored consumer lag, runbooks, and a deliberate plan for multi-region** — and it's worth getting all seven before serving real traffic.

## Authentication: SASL

Plaintext is fine for dev. In prod, configure SASL on the listener:

| Mechanism | Setup | Use when |
|---|---|---|
| `SASL/PLAIN` over TLS | Username/password | Quick start, internal-only |
| `SASL/SCRAM-SHA-512` | Salted, hashed creds in ZK/KRaft | Most internal services |
| `SASL/OAUTHBEARER` | OIDC tokens | Modern, multi-tenant |
| `SASL/GSSAPI` (Kerberos) | Enterprise | Already running Kerberos elsewhere |

Add a separate listener for clients and a different one for inter-broker:

```
listeners=BROKER://0.0.0.0:9091,EXTERNAL://0.0.0.0:9092
listener.security.protocol.map=BROKER:SASL_SSL,EXTERNAL:SASL_SSL
inter.broker.listener.name=BROKER
```

## Authorization: ACLs

Once authenticated, what's the user allowed to do?

```bash
# allow user "billing" to read orders
docker exec -it kafka kafka-acls --bootstrap-server localhost:9092 \
  --add --allow-principal User:billing \
  --operation Read --topic orders --group billing-svc

# allow user "checkout" to write to orders
docker exec -it kafka kafka-acls --bootstrap-server localhost:9092 \
  --add --allow-principal User:checkout \
  --operation Write --topic orders
```

Default deny: with `allow.everyone.if.no.acl.found=false`, anything not explicitly granted is rejected. Set this. Otherwise ACLs are advisory.

## Encryption

Two flavors:

- **In transit (TLS):** required. Configure on every listener.
- **At rest:** use disk encryption (LUKS, EBS encryption). Kafka itself doesn't encrypt records on disk.

If you need end-to-end encryption *of payloads*, encrypt at the producer (envelope encryption with a KMS). Kafka itself sees opaque bytes.

## Multi-AZ replication within a region

```
                AZ-A          AZ-B          AZ-C
              broker 1      broker 2      broker 3
                 │             │             │
                 └────── replication ────────┘
```

With RF=3 and one broker per AZ, an AZ outage costs you nothing. Use `broker.rack` to tell Kafka about AZs:

```
broker.rack=us-east-1a    # per broker, in server.properties
```

Then create topics with `--replica-placement` or rely on the default rack-aware placement. Kafka spreads replicas across racks for you.

## Multi-region

Two real patterns. Pick one consciously:

### MirrorMaker 2

Async replication of topics from cluster A to cluster B. Simple, eventual.

```
+-----------+    MM2    +-----------+
| us-east   │──────────►│ us-west   │
| (primary) │           │ (replica) │
+-----------+           +-----------+
```

Best for: DR, geo-near-reads. Not for: synchronous cross-region writes.

### Stretched cluster (rare)

One Kafka cluster spanning regions. Latency is brutal (cross-region replication on every write). Almost never the right answer — but Confluent and Aiven sell managed flavors.

Default: **active/passive MM2 between regions**. If you actually need active/active, you've signed up for serious distributed-systems complexity.

## Quotas

Stop one consumer from eating the cluster:

```bash
docker exec -it kafka kafka-configs --bootstrap-server localhost:9092 \
  --alter --add-config 'producer_byte_rate=1048576,consumer_byte_rate=2097152' \
  --entity-type users --entity-name billing
```

1 MB/s producer, 2 MB/s consumer for the `billing` user. Set quotas on every external-facing tenant.

## The on-call expectations

What should an on-call engineer be able to do without paging the team lead?

- [ ] Identify which consumer has lag and check whether the consumer service itself is healthy.
- [ ] Roll a broker safely (one at a time, wait for URP=0).
- [ ] Read a `kafka-topics --describe` and identify under-replicated partitions.
- [ ] Reset a consumer group's offsets to a specific point.
- [ ] Throttle a producer/consumer that's overwhelming the cluster.
- [ ] Detect a runaway topic (no retention, growing forever).

If you can't say "yes" to all of these for your on-call rotation, you have runbook work to do before you're production-ready.

## Capacity check before scaling

Before adding brokers, check whether you can solve the problem with:

1. Increased partition counts (only if traffic is even).
2. Tuned producers (batching/compression).
3. Faster consumers (more parallelism, batched downstream writes).

Adding brokers and reassigning partitions is expensive in bandwidth and operator time. Save it for when the existing brokers are genuinely the bottleneck.

## Common pitfalls

- "We'll add security later." Later never comes; meanwhile your topic names leak across teams.
- ACLs without `allow.everyone.if.no.acl.found=false` → ACLs do nothing.
- One Kafka cluster shared by all teams → noisy neighbors, contention on `__consumer_offsets`. Split by domain when you outgrow.
- MM2 set up but never tested. Run a failover drill quarterly.
- No quotas → one bad consumer brings down the cluster.

## What's next

Three labs that put EOS, performance, and operations into your hands.

→ [hands-on/lab-01-exactly-once.md](hands-on/lab-01-exactly-once.md)
