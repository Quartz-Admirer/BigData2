import argparse
import html
import os
import re
import unicodedata

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


MAX_TITLE_LENGTH = 120


def create_spark(app_name):
    return SparkSession.builder.appName(app_name).getOrCreate()


def normalize_title_for_filename(title):
    normalized_title = title.strip()
    ascii_candidate = unicodedata.normalize("NFKD", normalized_title).encode("ascii", "ignore").decode("ascii")
    ascii_candidate = re.sub(r"\s+", "_", ascii_candidate)
    ascii_candidate = re.sub(r"[^0-9A-Za-z_]+", "_", ascii_candidate)
    ascii_candidate = re.sub(r"_+", "_", ascii_candidate).strip("._")
    if ascii_candidate:
        return ascii_candidate[:MAX_TITLE_LENGTH].rstrip("._") or "untitled"

    unicode_candidate = re.sub(r"\s+", "_", normalized_title)
    unicode_candidate = re.sub(r"[^\w]+", "_", unicode_candidate, flags=re.UNICODE)
    unicode_candidate = re.sub(r"_+", "_", unicode_candidate).strip("._")
    if not unicode_candidate:
        return "untitled"
    return unicode_candidate[:MAX_TITLE_LENGTH].rstrip("._") or "untitled"


def clean_plain_text(text):
    cleaned = html.unescape(text or "")
    cleaned = cleaned.replace("\r\n", "\n").replace("\r", "\n").replace("\xa0", " ")
    cleaned = re.sub(r"<!--.*?-->", " ", cleaned, flags=re.S)
    cleaned = re.sub(r"<ref\b[^>/]*/\s*>", " ", cleaned, flags=re.I)
    cleaned = re.sub(r"<ref\b[^>]*>.*?</ref>", " ", cleaned, flags=re.I | re.S)
    cleaned = re.sub(r"<br\s*/?>", "\n", cleaned, flags=re.I)
    cleaned = re.sub(r"</?[^>]+>", " ", cleaned)

    previous = None
    while previous != cleaned:
        previous = cleaned
        cleaned = re.sub(r"\[\[(?:[^\]|]+\|)?([^\]]+)\]\]", r"\1", cleaned)
        cleaned = re.sub(r"\[(https?://[^\s\]]+)\s+([^\]]+)\]", r"\2", cleaned)
        cleaned = re.sub(r"\[(https?://[^\]]+)\]", " ", cleaned)
        cleaned = re.sub(r"\{\{[^{}]*\}\}", " ", cleaned, flags=re.S)

    cleaned = re.sub(r"(?:\s*Category:[^\n\r]+)+\s*$", " ", cleaned)
    cleaned = re.sub(r"(?:\s*File:[^\n\r]+)+\s*$", " ", cleaned)
    cleaned = re.sub(r"(?:\s*Image:[^\n\r]+)+\s*$", " ", cleaned)
    cleaned = re.sub(r"={2,}\s*(.*?)\s*={2,}", r"\n\1\n", cleaned)
    cleaned = re.sub(r"\b(?:left|right|center|thumb|upright)\|", " ", cleaned, flags=re.I)
    cleaned = re.sub(r"(?<=\s)[#*]+\s*(?=[\"A-Z])", "\n", cleaned)
    cleaned = re.sub(r"(?:\s*\*\s*){2,}", "\n", cleaned)
    cleaned = re.sub(r"(^|\n)\s*[*#;:]+\s*", r"\1", cleaned)
    cleaned = re.sub(r"(^|\n)\s*[-|!]+\s*", r"\1", cleaned)
    cleaned = cleaned.replace("'''", "").replace("''", "")
    cleaned = re.sub(r"\[[0-9]+\]", " ", cleaned)
    cleaned = re.sub(r"__\w+__", " ", cleaned)
    cleaned = cleaned.replace("[[", " ").replace("]]", " ").replace("{{", " ").replace("}}", " ")
    cleaned = cleaned.replace("|", " ")
    cleaned = re.sub(r"\s+([,.;:!?])", r"\1", cleaned)
    cleaned = re.sub(r"[ \t]+", " ", cleaned)
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned)
    return cleaned.strip()


def create_documents(parquet_path, output_dir, limit):
    spark = create_spark("data preparation")
    os.makedirs(output_dir, exist_ok=True)
    df = (
        spark.read.parquet(parquet_path)
        .select("id", "title", "text")
        .where(F.col("id").isNotNull() & F.col("title").isNotNull() & F.col("text").isNotNull())
        .where(F.length(F.trim(F.col("text"))) > 0)
        .orderBy("id")
        .limit(limit)
    )

    def write_document(row):
        safe_title = normalize_title_for_filename(row["title"])
        cleaned_text = clean_plain_text(row["text"])
        if not cleaned_text:
            return
        path = os.path.join(output_dir, f"{row['id']}_{safe_title}.txt")
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(cleaned_text)

    df.foreach(write_document)
    spark.stop()


def load_titles(spark, parquet_path):
    if not parquet_path:
        return None
    return (
        spark.read.parquet(parquet_path)
        .select(F.col("id").cast("string").alias("doc_id"), F.col("title").cast("string").alias("title"))
        .where(F.col("doc_id").isNotNull() & F.col("title").isNotNull())
    )


def build_documents_frame(spark, input_path):
    sc = spark.sparkContext

    def transform_file(item):
        path, text = item
        filename = path.rsplit("/", 1)[-1]
        if not filename.endswith(".txt"):
            return None
        stem = filename[:-4]
        if "_" not in stem:
            return None
        doc_id, encoded_title = stem.split("_", 1)
        filename_title = re.sub(r"_+", " ", encoded_title).strip()
        filename_title = re.sub(r"\s+", " ", filename_title).strip()
        normalized_text = clean_plain_text(text)
        normalized_text = re.sub(r"\s+", " ", normalized_text).strip()
        if not doc_id or not filename_title or not normalized_text:
            return None
        return doc_id, filename_title, normalized_text

    return (
        sc.wholeTextFiles(input_path)
        .map(transform_file)
        .filter(lambda item: item is not None)
        .toDF(["doc_id", "filename_title", "text"])
    )


def to_index_input(input_path, output_path, parquet_path=None):
    spark = create_spark("index input preparation")
    documents = build_documents_frame(spark, input_path)
    titles = load_titles(spark, parquet_path)

    if titles is not None:
        documents = documents.join(titles, "doc_id", "left").withColumn(
            "title", F.coalesce(F.col("title"), F.col("filename_title"))
        )
    else:
        documents = documents.withColumn("title", F.col("filename_title"))

    (
        documents.withColumn("title", F.trim(F.regexp_replace(F.col("title"), r"\s+", " ")))
        .withColumn("text", F.trim(F.regexp_replace(F.col("text"), r"\s+", " ")))
        .where((F.length(F.col("title")) > 0) & (F.length(F.col("text")) > 0))
        .select(F.concat_ws("\t", "doc_id", "title", "text").alias("value"))
        .coalesce(1)
        .write.mode("overwrite")
        .text(output_path)
    )
    spark.stop()


def main():
    parser = argparse.ArgumentParser()
    subparsers = parser.add_subparsers(dest="command", required=True)

    documents = subparsers.add_parser("documents")
    documents.add_argument("--parquet-path", required=True)
    documents.add_argument("--output-dir", default="data")
    documents.add_argument("--limit", type=int, default=1000)

    index_input = subparsers.add_parser("input")
    index_input.add_argument("--input-path", required=True)
    index_input.add_argument("--output-path", required=True)
    index_input.add_argument("--parquet-path")

    args = parser.parse_args()

    if args.command == "documents":
        create_documents(args.parquet_path, args.output_dir, args.limit)
        return

    to_index_input(args.input_path, args.output_path, args.parquet_path)


if __name__ == "__main__":
    main()
