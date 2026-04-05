import argparse
import sys
import time

from cassandra.cluster import Cluster
from cassandra import InvalidRequest


def connect(hosts, keyspace):
    last_error = None
    for _ in range(60):
        try:
            cluster = Cluster(hosts)
            session = cluster.connect(keyspace)
            return cluster, session
        except Exception as exc:
            last_error = exc
            time.sleep(2)
    raise last_error


def table_count(session, table_name):
    return session.execute(f"SELECT COUNT(*) FROM {table_name}").one().count


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--keyspace", default="search_engine")
    args = parser.parse_args()

    cluster, session = connect(["cassandra-server"], args.keyspace)
    try:
        for table_name in ("vocabulary", "postings", "statistics"):
            try:
                print(f"{table_name}\t{table_count(session, table_name)}")
            except InvalidRequest:
                print(f"{table_name}\tmissing")

        try:
            for row in session.execute("SELECT name, value FROM statistics"):
                print(f"stat\t{row.name}\t{row.value}")
        except InvalidRequest:
            pass
    finally:
        cluster.shutdown()
    return 0


if __name__ == "__main__":
    sys.exit(main())
