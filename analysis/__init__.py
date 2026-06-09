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


def analyze_sentence_with_sglang(sentence: str) -> dict:
    """Send sentence to SGLang server for linguistic analysis."""
    prompt = f"""
Analyze this German sentence for language learning purposes. Provide:
1. TeKaMoLo word order pattern (Temporal, Kausal, Modal, Lokal)
2. Part-of-speech tags for each word
3. Dependency parse structure
4. Brief explanation of any complex constructions
5. Difficulty level for B1/B2 learners (A1-C2)

Sentence: "{sentence}"

Respond ONLY with valid JSON in this format:
{{
    "tekamolo_pattern": "string describing the pattern found or 'none'",
    "pos_tags": ["list of POS tags in order"],
    "dependencies": "string describing dependency relations",
    "explanation": "brief explanation in German for learners",
    "difficulty_level": "A1|A2|B1|B2|C1|C2",
    "confidence": 0.0-1.0
}}
"""

    payload = {
        "text": prompt,
        "sampling_params": {
            "temperature": 0.1,
            "top_p": 0.9,
            "max_new_tokens": 500,
        }
    }

    try:
        response = requests.post(SGLANG_ENDPOINT, json=payload, timeout=30)
        response.raise_for_status()
        result = response.json()

        # Extract generated text from SGLang response
        generated_text = result.get("text", "").strip()

        # Try to parse JSON from the response
        try:
            # Find JSON object in the response
            start = generated_text.find('{')
            end = generated_text.rfind('}') + 1
            if start >= 0 and end > start:
                json_str = generated_text[start:end]
                return json.loads(json_str)
            else:
                raise ValueError("No JSON object found in response")
        except (json.JSONDecodeError, ValueError) as e:
            logger.warning(f"Failed to parse SGLang JSON response: {e}")
            logger.warning(f"Raw response: {generated_text}")
            # Return fallback analysis
            return {
                "tekamolo_pattern": "parse_failed",
                "pos_tags": [],
                "dependencies": "parse_failed",
                "explanation": "Analysis parsing failed",
                "difficulty_level": "B1",
                "confidence": 0.0
            }

    except requests.exceptions.RequestException as e:
        logger.error(f"SGLang request failed: {e}")
        raise


def process_sentences_batch(nlp, sentences_table, analyses_table, batch_data):
    """Process a batch of sentences through SGLang analysis."""
    now = datetime.now(timezone.utc)

    # Extract sentences from batch
    sentences = []
    sentence_metadata = []  # Store article info for each sentence

    for article in batch_data:
        content = article.get("content")
        if not content:
            continue

        doc = nlp(content)
        for i, sent in enumerate(doc.sents):
            text = sent.text.strip()
            if text and len(text) > 5:  # Skip very short sentences
                sentences.append(text)
                sentence_metadata.append({
                    "article_url": article.get("url"),
                    "article_title": article.get("title"),
                    "sentence_index": i,
                    "sentence": text
                })

    if not sentences:
        return 0

    # Analyze each sentence with SGLang
    analyses = []
    for i, sentence in enumerate(sentences):
        try:
            analysis = analyze_sentence_with_sglang(sentence)
            analyses.append(analysis)
            logger.debug(f"Analyzed sentence {i+1}/{len(sentences)}: {sentence[:50]}...")
        except Exception as e:
            logger.error(f"Failed to analyze sentence: {e}")
            # Provide fallback analysis
            analyses.append({
                "tekamolo_pattern": "error",
                "pos_tags": [],
                "dependencies": "error",
                "explanation": f"Analysis failed: {str(e)}",
                "difficulty_level": "B1",
                "confidence": 0.0
            })

    # Prepare data for Iceberg insertion
    if analyses:
        arrow_table = pa.table(
            {
                "article_url": pa.array([m["article_url"] for m in sentence_metadata], type=pa.string()),
                "article_title": pa.array([m["article_title"] for m in sentence_metadata], type=pa.string()),
                "sentence_index": pa.array([m["sentence_index"] for m in sentence_metadata], type=pa.int32()),
                "sentence": pa.array([m["sentence"] for m in sentence_metadata], type=pa.string()),
                "analysis_json": pa.array([json.dumps(a) for a in analyses], type=pa.string()),
                "analyzed_at": pa.array([now] * len(analyses), type=pa.timestamp("us", tz="UTC")),
            }
        )

        analyses_table.append(arrow_table)
        logger.info(f"Stored {len(analyses)} sentence analyses to Iceberg")
        return len(analyses)

    return 0


def main():
    """Main analysis worker loop - reads unanalyzed sentences from Iceberg."""
    logger.info("Starting German sentence analysis worker...")

    # Initialize spaCy
    try:
        nlp = spacy.load("de_core_news_sm")
        logger.info("Loaded spaCy German model")
    except OSError:
        logger.error("German spaCy model not found. Run: python3 -m spacy download de_core_news_sm")
        return

    # Initialize Iceberg
    try:
        sentences_table, analyses_table = initialize_tables()
        logger.info("Initialized Iceberg tables")
    except Exception as e:
        logger.error(f"Failed to initialize Iceberg: {e}")
        return

    batch_size = 50
    processed_count = 0

    try:
        while True:
            # Get sentences that haven't been analyzed yet
            # We'll do a simple approach: get all sentences and filter those not in analyses table
            # For production, you'd want a more efficient watermark or join approach

            sentences_df = sentences_table.scan().to_arrow()
            analyses_df = analyses_table.scan().to_arrow() if analyses_table.scan().count_rows() > 0 else None

            if analyses_df is not None:
                # Find sentences not yet analyzed (simplified - in practice use proper anti-join)
                sentence_keys = set(zip(
                    sentences_df.column("article_url").to_pylist(),
                    sentences_df.column("sentence").to_pylist()
                ))
                analyzed_keys = set(zip(
                    analyses_df.column("article_url").to_pylist(),
                    analyses_df.column("sentence").to_pylist()
                ))

                # Get unanalyzed sentences
                unanalyzed_indices = [
                    i for i, (url, sent) in enumerate(zip(
                        sentences_df.column("article_url").to_pylist(),
                        sentences_df.column("sentence").to_pylist()
                    )) if (url, sent) not in analyzed_keys
                ]
            else:
                # No analyses yet, process all sentences
                unanalyzed_indices = list(range(len(sentences_df)))

            if not unanalyzed_indices:
                logger.info("No new sentences to analyze. Waiting...")
                time.sleep(30)  # Wait before checking again
                continue

            # Process batch of unanalyzed sentences
            batch_sentences = []
            batch_metadata = []

            for idx in unanalyzed_indices[:batch_size]:
                sentence = sentences_df.column("sentence")[idx].as_py()
                batch_sentences.append(sentence)
                batch_metadata.append({
                    "article_url": sentences_df.column("article_url")[idx].as_py(),
                    "article_title": sentences_df.column("article_title")[idx].as_py() if sentences_df.column("article_title")[idx] is not None else "",
                    "sentence_index": sentences_df.column("sentence_index")[idx].as_py(),
                    "sentence": sentence
                })

            if batch_sentences:
                # Analyze each sentence with SGLang
                analyses = []
                for sentence in batch_sentences:
                    try:
                        analysis = analyze_sentence_with_sglang(sentence)
                        analyses.append(analysis)
                    except Exception as e:
                        logger.error(f"Failed to analyze sentence: {e}")
                        analyses.append({
                            "tekamolo_pattern": "error",
                            "pos_tags": [],
                            "dependencies": "error",
                            "explanation": f"Analysis failed: {str(e)}",
                            "difficulty_level": "B1",
                            "confidence": 0.0
                        })

                # Store analyses
                if analyses:
                    now = datetime.now(timezone.utc)
                    arrow_table = pa.table(
                        {
                            "article_url": pa.array([m["article_url"] for m in batch_metadata], type=pa.string()),
                            "article_title": pa.array([m["article_title"] for m in batch_metadata], type=pa.string()),
                            "sentence_index": pa.array([m["sentence_index"] for m in batch_metadata], type=pa.int32()),
                            "sentence": pa.array([m["sentence"] for m in batch_metadata], type=pa.string()),
                            "analysis_json": pa.array([json.dumps(a) for a in analyses], type=pa.string()),
                            "analyzed_at": pa.array([now] * len(analyses), type=pa.timestamp("us", tz="UTC")),
                        }
                    )

                    analyses_table.append(arrow_table)
                    processed_count += len(analyses)
                    logger.info(f"Stored {len(analyses)} sentence analyses. Total: {processed_count}")

            # Wait before next batch
            time.sleep(10)

    except KeyboardInterrupt:
        logger.info("Received shutdown signal")
    finally:
        logger.info(f"Analysis worker shut down. Total processed: {processed_count}")


if __name__ == "__main__":
    main()