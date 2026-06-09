"""
Airflow DAG for scheduling German sentence syntax analysis.
Runs the analysis worker periodically to process new sentences.
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2026, 6, 8),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
dag = DAG(
    'german_sentence_syntax_analysis',
    default_args=default_args,
    description='Analyze German sentences for syntactic patterns using SGLang LLM',
    schedule_interval=timedelta(hours=1),  # Run every hour
    catchup=False,
    tags=['language-learning', 'nlp', 'analysis'],
)

def check_sglang_service():
    """Check if SGLang service is available before running analysis."""
    import requests
    import logging

    logger = logging.getLogger(__name__)
    try:
        response = requests.get("http://localhost:30000/health", timeout=10)
        response.raise_for_status()
        logger.info("SGLang service is healthy")
        return True
    except Exception as e:
        logger.error(f"SGLang service check failed: {e}")
        raise

def run_analysis_worker():
    """Run the analysis worker script."""
    import subprocess
    import logging

    logger = logging.getLogger(__name__)
    try:
        # Run the analysis worker as a subprocess
        result = subprocess.run(
            ["python3", "-m", "analysis.__init__"],
            capture_output=True,
            text=True,
            timeout=3600  # 1 hour timeout
        )

        if result.returncode != 0:
            logger.error(f"Analysis worker failed: {result.stderr}")
            raise RuntimeError(f"Analysis worker failed: {result.stderr}")

        logger.info(f"Analysis worker completed successfully: {result.stdout}")
        return result.stdout

    except subprocess.TimeoutExpired:
        logger.error("Analysis worker timed out after 1 hour")
        raise
    except Exception as e:
        logger.error(f"Failed to run analysis worker: {e}")
        raise

# Define tasks
check_sglang = PythonOperator(
    task_id='check_sglang_service',
    python_callable=check_sglang_service,
    dag=dag,
)

run_analysis = PythonOperator(
    task_id='run_analysis_worker',
    python_callable=run_analysis_worker,
    dag=dag,
)

# Set task dependencies
check_sglang >> run_analysis