import argparse
import subprocess
import time

from cassandra.cluster import Cluster


def stream_hdfs_lines(path):
    process = subprocess.Popen(
        ["hdfs", "dfs", "-cat", f"{path}/part-*"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    assert process.stdout is not None
    try:
        for line in process.stdout:
            yield line.rstrip("\n")
    finally:
        if process.stdout is not None:
            process.stdout.close()
        stderr = process.stderr.read() if process.stderr is not None else ""
        return_code = process.wait()
        if return_code != 0:
            raise RuntimeError(stderr.strip() or f"Failed to read HDFS path: {path}")


def connect(hosts):
    last_error = None
    for _ in range(60):
        try:
            cluster = Cluster(hosts)
            session = cluster.connect()
            return cluster, session
        except Exception as exc:
            last_error = exc
            time.sleep(2)
    raise last_error


def ensure_schema(session, keyspace):
    session.execute(
        f"""
        CREATE KEYSPACE IF NOT EXISTS {keyspace}
        WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 1}}
        """
    )
    session.set_keyspace(keyspace)
    session.execute("CREATE TABLE IF NOT EXISTS vocabulary (term text PRIMARY KEY, doc_freq int)")
    session.execute(
        "CREATE TABLE IF NOT EXISTS postings (term text, doc_id text, title text, doc_length int, term_freq int, PRIMARY KEY ((term), doc_id))"
    )
    session.execute("CREATE TABLE IF NOT EXISTS statistics (name text PRIMARY KEY, value double)")


def truncate_tables(session):
    for table_name in ("postings", "vocabulary", "statistics"):
        session.execute(f"TRUNCATE {table_name}")


def load_postings(session, path):
    insert_posting = session.prepare(
        "INSERT INTO postings (term, doc_id, title, doc_length, term_freq) VALUES (?, ?, ?, ?, ?)"
    )
    for line in stream_hdfs_lines(path):
        if not line:
            continue

        parts = line.split("\t", 4)
        if len(parts) != 5:
            raise RuntimeError(f"Malformed posting line: {line}")

        term, doc_id, title, doc_length, term_freq = parts
        session.execute(insert_posting, (term, doc_id, title, int(doc_length), int(term_freq)))


def load_vocabulary(session, path):
    insert_vocabulary = session.prepare("INSERT INTO vocabulary (term, doc_freq) VALUES (?, ?)")
    for line in stream_hdfs_lines(path):
        if not line:
            continue

        parts = line.split("\t", 1)
        if len(parts) != 2:
            raise RuntimeError(f"Malformed vocabulary line: {line}")

        term, doc_freq = parts
        session.execute(insert_vocabulary, (term, int(doc_freq)))


def load_statistics(session, path):
    insert_statistic = session.prepare("INSERT INTO statistics (name, value) VALUES (?, ?)")
    for line in stream_hdfs_lines(path):
        if not line:
            continue

        parts = line.split("\t", 1)
        if len(parts) != 2:
            raise RuntimeError(f"Malformed statistics line: {line}")

        name, value = parts
        session.execute(insert_statistic, (name, float(value)))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--keyspace", default="search_engine")
    parser.add_argument("--hosts", default="cassandra-server")
    parser.add_argument("--index-path", default="/indexer/index")
    parser.add_argument("--vocabulary-path", default="/indexer/vocabulary")
    parser.add_argument("--statistics-path", default="/indexer/statistics")
    args = parser.parse_args()

    hosts = [host.strip() for host in args.hosts.split(",") if host.strip()]
    cluster, session = connect(hosts)
    try:
        ensure_schema(session, args.keyspace)
        truncate_tables(session)
        load_postings(session, args.index_path)
        load_vocabulary(session, args.vocabulary_path)
        load_statistics(session, args.statistics_path)
    finally:
        cluster.shutdown()


if __name__ == "__main__":
    main()
