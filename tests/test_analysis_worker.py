import json
import pytest
from unittest.mock import Mock, patch

# Import the functions we want to test
import sys
sys.path.append('.')
from analysis import analyze_sentence_with_sglang, process_sentences_batch, initialize_tables, create_catalog, ensure_table, ANALYSES_SCHEMA

def test_analyze_sentence_with_sglang_success():
    """Test successful SGLang analysis."""
    mock_response = Mock()
    mock_response.json.return_value = {
        "text": '{"tekamolo_pattern": "Modal-Lokal", "pos_tags": ["ADV", "ADV", "VERB"], "dependencies": "advmod -> advmod -> root", "explanation": "Modal adverb before lokal adverb", "difficulty_level": "B1", "confidence": 0.9}'
    }
    mock_response.raise_for_status.return_value = None

    with patch('requests.post', return_value=mock_response):
        result = analyze_sentence_with_sglang("Test sentence")

        assert result["tekamolo_pattern"] == "Modal-Lokal"
        assert result["pos_tags"] == ["ADV", "ADV", "VERB"]
        assert result["confidence"] == 0.9

def test_analyze_sentence_with_sglang_fallback():
    """Test fallback when SGLang returns invalid JSON."""
    mock_response = Mock()
    mock_response.json.return_value = {
        "text": 'Invalid JSON response'
    }
    mock_response.raise_for_status.return_value = None

    with patch('requests.post', return_value=mock_response):
        result = analyze_sentence_with_sglang("Test sentence")

        assert result["tekamolo_pattern"] == "parse_failed"
        assert result["confidence"] == 0.0

def test_analyze_sentence_with_sglang_error():
    """Test error handling when SGLang is unavailable."""
    with patch('requests.post', side_effect=Exception("Connection failed")):
        with pytest.raises(Exception):
            analyze_sentence_with_sglang("Test sentence")


def test_process_sentences_batch_empty():
    """Test processing empty batch."""
    import pyarrow as pa
    from pyiceberg.table import Table

    # Mock tables
    sentences_table = Mock(spec=Table)
    analyses_table = Mock(spec=Table)

    # Import function
    from analysis import process_sentences_batch

    # Mock spaCy
    with patch('spacy.load') as mock_spacy:
        mock_nlp = Mock()
        mock_doc = Mock()
        mock_sent = Mock()
        mock_sent.text.strip.return_value = ""
        mock_doc.sents = [mock_sent]
        mock_nlp.return_value = mock_doc
        mock_spacy.return_value = mock_nlp

        result = process_sentences_batch(mock_nlp, sentences_table, analyses_table, [])
        assert result == 0

def test_process_sentences_batch_with_data():
    """Test processing batch with sentences."""
    import pyarrow as pa
    from pyiceberg.table import Table

    # Mock tables
    sentences_table = Mock(spec=Table)
    analyses_table = Mock(spec=Table)

    # Mock arrow table return
    mock_arrow_table = Mock()
    analyses_table.append = Mock()

    # Import function
    from analysis import process_sentences_batch

    # Mock spaCy to return one sentence
    with patch('spacy.load') as mock_spacy:
        mock_nlp = Mock()
        mock_doc = Mock()
        mock_sent = Mock()
        mock_sent.text.strip.return_value = "Dies ist ein Testsatz."
        mock_doc.sents = [mock_sent]
        mock_nlp.return_value = mock_doc
        mock_spacy.return_value = mock_nlp

        # Mock SGLang analysis
        with patch('analysis.analyze_sentence_with_sglang') as mock_analyze:
            mock_analyze.return_value = {
                "tekamolo_pattern": "none",
                "pos_tags": ["DET", "VERB", "ADJ", "NOUN", "."],
                "dependencies": "simple",
                "explanation": "simple sentence",
                "difficulty_level": "A1",
                "confidence": 0.95
            }

            batch_data = [{"content": "Dies ist ein Testsatz.", "title": "Test", "url": "http://test"}]
            result = process_sentences_batch(mock_nlp, sentences_table, analyses_table, batch_data)

            assert result == 1
            analyses_table.append.assert_called_once()


def test_initialize_tables():
    """Test table initialization."""
    # Mock catalog
    mock_catalog = Mock()
    mock_catalog.create_namespace = Mock()
    from pyiceberg.exceptions import NoSuchTableError
    mock_catalog.load_table = Mock(side_effect=NoSuchTableError("Table not found"))  # Simulate table not existing
    mock_catalog.create_table = Mock()

    with patch('analysis.load_catalog', return_value=mock_catalog):
        from analysis import initialize_tables
        sentences_table, analyses_table = initialize_tables()

        # Should have called create_namespace for "processed"
        mock_catalog.create_namespace.assert_any_call("processed")
        # Should have called create_table for both tables
        assert mock_catalog.create_table.call_count == 2


def test_ensure_table():
    """Test ensure_table function."""
    mock_catalog = Mock()

    with patch('analysis.load_catalog', return_value=mock_catalog):
        from analysis import ensure_table, NoSuchTableError

        # Test when table exists (no exception)
        mock_catalog.load_table.return_value = Mock()
        table = ensure_table(mock_catalog, "test_ns", "test_table", None)
        assert table is not None
        mock_catalog.load_table.assert_called_once_with("test_ns.test_table")

        # Test when table doesn't exist (NoSuchTableError)
        mock_catalog.load_table.side_effect = NoSuchTableError("Table not found")
        mock_catalog.create_table.return_value = Mock()
        table = ensure_table(mock_catalog, "test_ns", "test_table", None)
        assert table is not None
        mock_catalog.create_table.assert_called_once()