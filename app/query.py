import math
import re
import select
import sys
import time

from cassandra.cluster import Cluster
from pyspark.sql import SparkSession


def tokenize(text):
    return [token for token in re.findall(r"\w+", text.lower(), flags=re.UNICODE) if any(char.isalnum() for char in token)]


def connect(hosts):
    last_error = None
    for _ in range(30):
        try:
            cluster = Cluster(hosts)
            session = cluster.connect("search_engine")
            return cluster, session
        except Exception as exc:
            last_error = exc
            time.sleep(2)
    raise last_error


def get_query_text():
    if not sys.stdin.isatty():
        ready, _, _ = select.select([sys.stdin], [], [], 0)
        if ready:
            stdin_text = sys.stdin.read().strip()
            if stdin_text:
                return stdin_text
    if len(sys.argv) > 1:
        return " ".join(sys.argv[1:]).strip()
    return ""


def main():
    query_text = get_query_text()
    query_terms = tokenize(query_text)
    if not query_terms:
        print("No searchable terms were found in the query.")
        return 0

    spark = SparkSession.builder.appName("bm25-search").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    cluster, session = connect(["cassandra-server"])
    total_docs_row = session.execute("SELECT value FROM statistics WHERE name = 'TOTAL_DOCS'").one()
    avg_doc_length_row = session.execute("SELECT value FROM statistics WHERE name = 'AVG_DOC_LENGTH'").one()
    if total_docs_row is None or avg_doc_length_row is None:
        raise RuntimeError("Index statistics are missing in Cassandra.")

    total_docs = float(total_docs_row.value)
    avg_doc_length = float(avg_doc_length_row.value)
    vocabulary_statement = session.prepare("SELECT doc_freq FROM vocabulary WHERE term = ?")
    postings_statement = session.prepare(
        "SELECT doc_id, title, doc_length, term_freq FROM postings WHERE term = ?"
    )

    rows = []
    for term in query_terms:
        vocabulary_row = session.execute(vocabulary_statement, (term,)).one()
        if vocabulary_row is None or vocabulary_row.doc_freq <= 0:
            continue
        doc_freq = float(vocabulary_row.doc_freq)
        for posting in session.execute(postings_statement, (term,)):
            rows.append(
                (
                    posting.doc_id,
                    posting.title,
                    float(posting.doc_length),
                    float(posting.term_freq),
                    doc_freq,
                )
            )

    if not rows:
        print("No results found.")
        cluster.shutdown()
        spark.stop()
        return 0

    k1 = 1.0
    b = 0.75
    total_docs_bc = spark.sparkContext.broadcast(total_docs)
    avg_doc_length_bc = spark.sparkContext.broadcast(avg_doc_length)

    def score_posting(row):
        doc_id, title, doc_length, term_freq, doc_freq = row
        idf = math.log(total_docs_bc.value / doc_freq) if doc_freq else 0.0
        denominator = term_freq + k1 * ((1 - b) + b * (doc_length / avg_doc_length_bc.value))
        score = 0.0
        if denominator:
            score = idf * (((k1 + 1) * term_freq) / denominator)
        return (doc_id, (title, score))

    partition_count = max(1, min(len(rows), spark.sparkContext.defaultParallelism or 1))
    top_results = (
        spark.sparkContext.parallelize(rows, partition_count)
        .map(score_posting)
        .reduceByKey(lambda left, right: (left[0], left[1] + right[1]))
        .takeOrdered(10, key=lambda item: (-item[1][1], item[0]))
    )

    for doc_id, (title, _) in top_results:
        print(f"{doc_id}\t{title}")

    cluster.shutdown()
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
