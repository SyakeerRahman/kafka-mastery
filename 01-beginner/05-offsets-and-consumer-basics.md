# 5. Offsets and consumer basics

## The one-sentence answer

A consumer's job is to **read records and remember its position (the offset) so it can pick up where it left off** — and almost every "Kafka is broken" issue at this tier is actually an offset issue.

## The mental model

```
partition 0:  [0][1][2][3][4][5][6][7][8][9][10][11]
                                    ^
                              committed offset = 4
                              (next read will be 5)
```

Each (consumer-group, topic, partition) triple has a **committed offset**. The broker stores it in an internal topic called `__consumer_offsets`. When the consumer restarts, it asks the broker "where was I?" and resumes there.

## What `auto.offset.reset` actually does

It applies **only** when there is no committed offset yet — i.e. a brand-new group, or a group whose offsets have expired.

| Value | Behavior on first run |
|---|---|
| `earliest` | Read from offset 0 (whole history) |
| `latest` | Read only records that arrive after you start |
| `none` | Throw an error |

After the first commit, this setting does nothing. The committed offset wins.

## Commits: auto vs manual

There are two ways the offset gets saved:

**Auto-commit** (the default):

```python
Consumer({
    "group.id": "demo",
    "enable.auto.commit": True,
    "auto.commit.interval.ms": 5000,   # every 5s
})
```

The client commits in the background on a timer. Easy, but it commits **whatever you've polled**, regardless of whether your processing succeeded. So if you crash mid-processing, you lose those records — auto-commit gives you **at-most-once** in practice.

**Manual commit**:

```python
Consumer({
    "group.id": "demo",
    "enable.auto.commit": False,
})

while True:
    msg = c.poll(1.0)
    if msg and not msg.error():
        process(msg)            # do the work
        c.commit(msg)           # then mark it done
```

Commit *after* processing → if you crash, you redo the record on restart → **at-least-once**. Almost always what you want.

## Resetting a group's offsets

Sometimes you need to replay. Stop the consumer first, then:

```bash
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group demo --topic orders --reset-offsets --to-earliest --execute
```

Other useful targets:

```bash
--to-latest                   # skip all backlog
--to-offset 42                # specific offset
--to-datetime 2026-05-24T00:00:00.000
--shift-by -1000              # rewind 1000 records
```

The group must have no active members; the broker refuses otherwise.

## Inspecting lag

How far behind is your consumer?

```bash
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe --group demo
```

```
TOPIC   PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID
orders  0          1042            1042            0    rdkafka-abc...
orders  1          988             1003            15   rdkafka-abc...
orders  2          1015            1015            0    rdkafka-abc...
```

LAG = LOG-END-OFFSET − CURRENT-OFFSET. Per partition. This is the number you alert on in production.

## Common pitfalls

- Expecting `auto.offset.reset=earliest` to re-read history on every restart. It doesn't.
- Auto-commit + processing that can fail → quietly losing records.
- Resetting offsets without stopping the consumer first → command fails or has no effect.
- One consumer "stuck" — actually the partition has no new data and the consumer is just polling. Check the partition's high watermark before assuming there's a bug.

## What's next

Time to put the lessons into practice. Three labs.

→ [hands-on/lab-01-first-cluster.md](hands-on/lab-01-first-cluster.md)
