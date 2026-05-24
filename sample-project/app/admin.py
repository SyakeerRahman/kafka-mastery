"""Tiny topic admin CLI: create / delete / list.

usage:
  python app/admin.py list
  python app/admin.py create <topic> [--partitions N] [--rf N]
  python app/admin.py delete <topic>
"""

import argparse
import sys

from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP = "localhost:9092"


def cmd_list(client):
    md = client.list_topics(timeout=5)
    for name in sorted(md.topics):
        t = md.topics[name]
        print(f"{name}\tpartitions={len(t.partitions)}")


def cmd_create(client, name, partitions, rf):
    topic = NewTopic(name, num_partitions=partitions, replication_factor=rf)
    fs = client.create_topics([topic])
    for t, f in fs.items():
        try:
            f.result()
            print(f"created {t} partitions={partitions} rf={rf}")
        except Exception as e:
            print(f"FAIL {t}: {e}", file=sys.stderr)
            sys.exit(1)


def cmd_delete(client, name):
    fs = client.delete_topics([name])
    for t, f in fs.items():
        try:
            f.result()
            print(f"deleted {t}")
        except Exception as e:
            print(f"FAIL {t}: {e}", file=sys.stderr)
            sys.exit(1)


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd", required=True)
    sub.add_parser("list")
    p_create = sub.add_parser("create")
    p_create.add_argument("name")
    p_create.add_argument("--partitions", type=int, default=3)
    p_create.add_argument("--rf", type=int, default=1)
    p_delete = sub.add_parser("delete")
    p_delete.add_argument("name")

    args = parser.parse_args()
    client = AdminClient({"bootstrap.servers": BOOTSTRAP})

    if args.cmd == "list":
        cmd_list(client)
    elif args.cmd == "create":
        cmd_create(client, args.name, args.partitions, args.rf)
    elif args.cmd == "delete":
        cmd_delete(client, args.name)


if __name__ == "__main__":
    main()
