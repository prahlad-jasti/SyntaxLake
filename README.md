# SyntaxLake
Ingests public foreign language content and analyzes them for users to learn more easily from

## Architecture

### Current Implementation
- **Scraper:** Golang/Colly fetches articles from tagesschau.de
- **Ingestion:** Redpanda Kafka queues article data
- **Consumer:** Python/spacy processes articles into sentences, stores in Iceberg
- **Storage:** Apache Iceberg data lake (raw articles, processed sentences)

### Planned Enhancement (Syntax Analysis Pipeline)
- **Analysis Worker:** Python service that:
  - Reads unanalyzed sentences from Iceberg
  - Calls SGLang-served LLM for deep linguistic analysis
  - Stores JSON analyses in new Iceberg table
- **Orchestration:** Apache Airflow schedules analysis worker hourly
- **LLM Service:** SGLang serving open-source LLMs (Mistral, Llama3) for JSON output

## Data Flow
1. Scraper → Redpanda (articles)
2. Consumer → Iceberg (raw.articles, processed.sentences)  
3. Analysis Worker ← Iceberg (sentences) → SGLang → Iceberg (processed.analyses)
4. Airflow → Triggers Analysis Worker hourly