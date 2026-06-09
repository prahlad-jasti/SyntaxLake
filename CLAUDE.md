# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Development Commands

**Build and Run:**
- Scraper (Go): `go run main.go` - fetches articles and publishes to Redpanda Kafka
- Consumer (Python): `python -m consumer.main` - consumes from Kafka, processes to Iceberg
- Analysis Worker (Python): `python -m analysis` - analyzes sentences via SGLang LLM
- Airflow: `airflow db init && airflow scheduler & airflow webserver -p 8080` - start Airflow services
- DAG Trigger: `airflow dags trigger german_sentence_syntax_analysis` - manually trigger analysis
- All services (Kafka, Iceberg, SGLang, etc.): `docker-compose up -d` - start via Docker Compose

**Testing:**
- Run all tests: `pytest`
- Run specific test: `pytest tests/test_analysis_worker.py::test_analyze_sentence_with_sglang_success -v`
- Run analysis worker tests: `pytest tests/test_analysis_worker.py`

**Development:**
- Install Go deps: `go mod tidy`
- Install Python deps: `pip install -r requirements.txt` (if requirements.txt exists)
- Check code formatting: `go fmt ./...` for Go, `black .` for Python
- Lint Python: `flake8 .` or `pylint analysis consumer dags`

## Code Architecture

**Overview:** SyntaxLake ingests German news articles, processes them into sentences, and performs linguistic analysis using LLMs for language learning insights.

**Components:**
1. **Scraper** (`main.go`, `scraper/`): Golang/Colly fetches latest articles from tagesschau.de, extracts full content, publishes to Redpanda Kafka topic `tagesschau-articles`
2. **Consumer** (`consumer/main.py`): Python/Kafka consumer reads articles, uses spaCy to split into sentences, stores raw articles in Iceberg `raw.tagesschau_articles` and sentences in `processed.tagesschau_sentences`
3. **Analysis Worker** (`analysis/__init__.py`): Python service polls unanalyzed sentences from Iceberg, sends to SGLang LLM endpoint for linguistic analysis (TeKaMoLo pattern, POS tags, dependencies, explanation, difficulty), stores results in `processed.tagesschau_sentence_analyses`
4. **Orchestration** (`dags/syntax_analysis_dag.py`): Airflow DAG runs hourly, checks SGLang health, triggers analysis worker subprocess
5. **Storage**: Apache Iceberg data lake via REST catalog (port 8181) with S3 backend (port 9000)
6. **LLM Service**: SGLang serving open-source LLMs (Mistral/Llama3) on port 30000 for structured JSON analysis output

**Data Flow:**
1. Scraper → Redpanda Kafka (`tagesschau-articles`)
2. Consumer → Iceberg (`raw.tagesschau_articles`, `processed.tagesschau_sentences`)
3. Analysis Worker ← Iceberg (sentences) → SGLang → Iceberg (`processed.tagesschau_sentence_analyses`)
4. Airflow → Triggers Analysis Worker hourly

**Key Interfaces:**
- Iceberg tables use PyArrow for efficient columnar storage
- SGLang communication via HTTP POST with JSON payload/temperature sampling
- Kafka clients use franz-go (Go) and confluent-kafka (Python)
- Airflow uses BashOperator/PythonOperator for task execution

## Testing Strategy

**Unit Tests:** Located in `tests/`, use pytest with mocking for external services
- Mock SGLang responses with `unittest.mock.patch`
- Mock Iceberg tables with `pyiceberg.table.Table` mocks
- Mock spaCy models to control sentence parsing
- Tests cover success cases, fallback handling, and error conditions

**Test Commands:**
- Full suite: `pytest`
- Specific module: `pytest tests/test_analysis_worker.py`
- Verbose single test: `pytest tests/test_analysis_worker.py::test_function_name -v`
- Coverage: `pytest --cov=analysis --cov=consumer`

**Best Practices:**
- Tests should mock all external dependencies (Kafka, Iceberg, SGLang, spaCy)
- Use fixture patterns for reusable mock objects
- Test both happy paths and error conditions
- Keep tests focused on single units of behavior

## Important Files

**Entry Points:**
- `main.go` - Scraper application entry
- `consumer/main.py` - Consumer application entry
- `analysis/__init__.py` - Analysis worker entry (runs as module)
- `dags/syntax_analysis_dag.py` - Airflow DAG definition

**Configuration:**
- Redpanda/Kafka: `localhost:19092` (broker), `tagesschau-articles` (topic)
- Iceberg Catalog: REST at `http://localhost:8181`, S3 at `http://localhost:9000`
- SGLang: `http://localhost:30000/generate` (analysis), `http://localhost:30000/health` (healthcheck) - serves Mistral 7B Instruct v0.2 via docker-compose
- Airflow: SQLite metadata DB, DAGs in `dags/` directory

**Schema Definitions:**
- Iceberg schemas defined in code using `pyiceberg.schema.Schema`
- Articles: `raw.tagesschau_articles` (title, url, content, etc.)
- Sentences: `processed.tagesschau_sentences` (article_url, sentence, index, tokenized_at)
- Analyses: `processed.tagesschau_sentence_analyses` (adds analysis_json, analyzed_at)

## Common Tasks

**Adding New Analysis Fields:**
1. Update `ANALYSES_SCHEMA` in `analysis/__init__.py`
2. Modify `analyze_sentence_with_sglang()` prompt and JSON parsing
3. Update `process_sentences_batch()` to handle new fields
4. Add corresponding test cases in `test_analysis_worker.py`

**Modifying Scraping Logic:**
1. Edit `scraper/scraper.go` collector rules
2. Adjust `Article` struct if needed
3. Update consumer to handle new fields
4. Test with `go run main.go` manually

**Changing Analysis Prompt:**
1. Modify prompt template in `analyze_sentence_with_sglang()`
2. Adjust JSON parsing logic if structure changes
3. Update test mocks to match new expected format
4. Verify SGLang can handle new prompt complexity

## Debugging Tips

**Service Checks:**
- Kafka: `docker-compose logs redpanda` or `rkd cluster info`
- Iceberg: Check catalog at `http://localhost:8181`, S3 at `http://localhost:9000`
- SGLang: `curl http://localhost:30000/health` and test generation endpoint
- Airflow: `airflow tasks list german_sentence_syntax_analysis` and check logs

**Log Levels:**
- Set `logging.basicConfig(level=logging.DEBUG)` in Python files for verbose output
- Go scraper logs to stdout via `log.Printf()`
- Airflow logs in `~/airflow/logs/` by default

**Data Verification:**
- Use Spark/Iceberg SQL: `spark-sql` to query Iceberg tables
- Check Kafka topics: `rkd topic consume tagesschau-articles`
- Verify table contents with Python Iceberg API directly
