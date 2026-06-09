"""
Syntax analysis worker for German sentences.
Polls sentences from Iceberg, analyzes via SGLang LLM, stores results.
"""
import json
import logging
import time
from datetime import datetime, timezone

import pyarrow as pa
import requests
import spacy
from confluent_kafka import Consumer, KafkaError
from pyiceberg.catalog import load_catalog
from pyiceberg.schema import Schema, NestedField
from pyiceberg.types import StringType, TimestamptzType, IntegerType
from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError
from consumer.main import SENTENCES_SCHEMA

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Configuration
REDPANDA_BROKER = "localhost:19092"
ANALYSIS_TOPIC = "sentences-for-analysis"
SGLANG_ENDPOINT = "http://localhost:30000/generate"
BATCH_SIZE = 10
FLUSH_INTERVAL_SECONDS = 30

# Iceberg tables
ARTICLES_TABLE = "raw.tagesschau_articles"
SENTENCES_TABLE = "processed.tagesschau_sentences"
ANALYSES_TABLE = "processed.tagesschau_sentence_analyses"

# Analysis schema
ANALYSES_SCHEMA = Schema(
    NestedField(1, "article_url", StringType(), required=False),
    NestedField(2, "article_title", StringType(), required=False),
    NestedField(3, "sentence_index", IntegerType(), required=False),
    NestedField(4, "sentence", StringType(), required=False),
    NestedField(5, "analysis_json", StringType(), required=False),
    NestedField(6, "analyzed_at", TimestamptzType(), required=False),
)


def create_catalog():
    """Create Iceberg REST catalog connection."""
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
    """Ensure Iceberg table exists, create if not."""
    try:
        catalog.create_namespace(namespace)
    except NamespaceAlreadyExistsError:
        pass  # Namespace already exists

    full_name = f"{namespace}.{table_name}"
    try:
        return catalog.load_table(full_name)
    except NoSuchTableError:
        return catalog.create_table(full_name, schema=schema)


def initialize_tables():
    """Initialize all required Iceberg tables."""
    catalog = create_catalog()

    # Ensure sentences table exists (should already from consumer)
    sentences_table = ensure_table(
        catalog, "processed", "tagesschau_sentences", SENTENCES_SCHEMA
    )

    # Create analyses table if not exists
    analyses_table = ensure_table(
        catalog, "processed", "tagesschau_sentence_analyses", ANALYSES_SCHEMA
    )

    return sentences_table, analyses_table