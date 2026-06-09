import json
import signal
import time
from datetime import datetime, timezone

import pyarrow as pa
import spacy
from confluent_kafka import Consumer, KafkaError
from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema
from pyiceberg.types import IntegerType, NestedField, StringType, TimestamptzType

REDPANDA_BROKER = "localhost:19092"
TOPIC = "tagesschau-articles"
BATCH_SIZE = 10
FLUSH_INTERVAL_SECONDS = 5

ARTICLE_SCHEMA = Schema(
    NestedField(1, "title", StringType(), required=False),
    NestedField(2, "url", StringType(), required=False),
    NestedField(3, "topline", StringType(), required=False),
    NestedField(4, "summary", StringType(), required=False),
    NestedField(5, "content", StringType(), required=False),
    NestedField(6, "image_url", StringType(), required=False),
    NestedField(7, "image_alt", StringType(), required=False),
    NestedField(8, "date", StringType(), required=False),
    NestedField(9, "ingested_at", TimestamptzType(), required=False),
)

SENTENCES_SCHEMA = Schema(
    NestedField(1, "article_url", StringType(), required=False),
    NestedField(2, "article_title", StringType(), required=False),
    NestedField(3, "sentence_index", IntegerType(), required=False),
    NestedField(4, "sentence", StringType(), required=False),
    NestedField(5, "tokenized_at", TimestamptzType(), required=False),
)


def create_catalog():
    return load_catalog(
        "rest",
        **{
            "type": "rest",
            "uri": "http://localhost:8181",
            "s3.endpoint": "http://localhost:9000",
            "s3.access-key-id": "admin",
            "s3.secret-access-key": "password",
        },
    )


def ensure_table(catalog, namespace, table_name, schema):
    try:
        catalog.create_namespace(namespace)
    except Exception:
        pass

    full_name = f"{namespace}.{table_name}"
    try:
        return catalog.load_table(full_name)
    except Exception:
        return catalog.create_table(full_name, schema=schema)


def write_batch(articles_table, sentences_table, nlp, articles):
    now = datetime.now(timezone.utc)

    arrow_table = pa.table(
        {
            "title": pa.array([a["title"] for a in articles], type=pa.string()),
            "url": pa.array([a["url"] for a in articles], type=pa.string()),
            "topline": pa.array([a.get("topline") for a in articles], type=pa.string()),
            "summary": pa.array([a.get("summary") for a in articles], type=pa.string()),
            "content": pa.array([a.get("content") for a in articles], type=pa.string()),
            "image_url": pa.array(
                [a.get("image_url") for a in articles], type=pa.string()
            ),
            "image_alt": pa.array(
                [a.get("image_alt") for a in articles], type=pa.string()
            ),
            "date": pa.array([a.get("date") for a in articles], type=pa.string()),
            "ingested_at": pa.array(
                [now] * len(articles), type=pa.timestamp("us", tz="UTC")
            ),
        }
    )
    articles_table.append(arrow_table)
    print(f"Wrote {len(articles)} articles to raw.tagesschau_articles")

    urls = []
    titles = []
    indices = []
    sentences = []

    for a in articles:
        content = a.get("content")
        if not content:
            continue
        doc = nlp(content)
        for i, sent in enumerate(doc.sents):
            text = sent.text.strip()
            if text:
                urls.append(a.get("url"))
                titles.append(a.get("title"))
                indices.append(i)
                sentences.append(text)

    if sentences:
        sentences_arrow = pa.table(
            {
                "article_url": pa.array(urls, type=pa.string()),
                "article_title": pa.array(titles, type=pa.string()),
                "sentence_index": pa.array(indices, type=pa.int32()),
                "sentence": pa.array(sentences, type=pa.string()),
                "tokenized_at": pa.array(
                    [now] * len(sentences), type=pa.timestamp("us", tz="UTC")
                ),
            }
        )
        sentences_table.append(sentences_arrow)
        print(f"Wrote {len(sentences)} sentences to processed.tagesschau_sentences")


def main():
    nlp = spacy.load("de_core_news_sm")

    catalog = create_catalog()
    articles_table = ensure_table(catalog, "raw", "tagesschau_articles", ARTICLE_SCHEMA)
    sentences_table = ensure_table(
        catalog, "processed", "tagesschau_sentences", SENTENCES_SCHEMA
    )

    consumer = Consumer(
        {
            "bootstrap.servers": REDPANDA_BROKER,
            "group.id": "iceberg-writer",
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([TOPIC])

    running = True

    def shutdown(sig, frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    batch = []
    last_flush = time.time()

    print(f"Consuming from '{TOPIC}'...")

    try:
        while running:
            msg = consumer.poll(1.0)

            if msg is None:
                if batch and time.time() - last_flush >= FLUSH_INTERVAL_SECONDS:
                    write_batch(articles_table, sentences_table, nlp, batch)
                    batch = []
                    last_flush = time.time()
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"Consumer error: {msg.error()}")
                continue

            article = json.loads(msg.value())
            batch.append(article)

            if len(batch) >= BATCH_SIZE:
                write_batch(articles_table, sentences_table, nlp, batch)
                batch = []
                last_flush = time.time()
    finally:
        if batch:
            write_batch(articles_table, sentences_table, nlp, batch)
        consumer.close()
        print("Consumer shut down.")


if __name__ == "__main__":
    main()
