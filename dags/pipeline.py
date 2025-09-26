# dags/clinical_trials_pipeline.py

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.papermill.operators.papermill import PapermillOperator
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta
import os

# --- Default Args ---
default_args = {
    'owner': 'your_team',
    'depends_on_past': False,
    'email_on_failure': True,
    'email': ['alerts@yourcompany.com'],
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# --- DAG Definition ---
with DAG(
    'clinical_trials_pipeline',
    default_args=default_args,
    description='Download, process, normalize, and store clinical trials',
    schedule_interval='0 2 1 * *',  # Daily at 2 AM on 1st of month
    start_date=days_ago(1),
    catchup=False,
    tags=['clinical', 'llm', 'mongo'],
) as dag:

    # --- STEP 1: Download Trials ---
    step1 = PapermillOperator(
        task_id='download_trials',
        input_nb=os.path.join(os.getenv('AIRFLOW_HOME', ''), 'notebooks/step1_download.ipynb'),
        output_nb='/tmp/step1_output_{{ ts_nodash }}.ipynb',
        parameters={'output_dir': '/opt/airflow/data/raw'},
    )

    # --- STEP 2: Concatenate Data ---
    step2 = PapermillOperator(
        task_id='concatenate_data',
        input_nb='/opt/airflow/notebooks/step2_concatenate.ipynb',
        output_nb='/tmp/step2_output_{{ ts_nodash }}.ipynb',
        parameters={
            'input_dir': '/opt/airflow/data/raw',
            'output_dir': '/opt/airflow/data/concatenated'
        },
    )

    # --- STEP 3: Submit LLM Batches ---
    llm_submit_tasks = []
    for i in range(1, 4):
        task = PapermillOperator(
            task_id=f'llm_submit_prompt{i}',
            input_nb=f'/opt/airflow/notebooks/step3_llm/submit_prompt{i}.ipynb',
            output_nb=f'/tmp/submit_prompt{i}_{{{{ ts_nodash }}}}.ipynb',
            parameters={'batch_dir': '/opt/airflow/data/llm_batches'},
        )
        llm_submit_tasks.append(task)

    # --- STEP 3: Wait & Download Results ---
    def wait_for_llm_results(**context):
        import time
        max_wait = 600
        check_interval = 30
        waited = 0
        batch_dir = '/opt/airflow/data/llm_batches'
        while waited < max_wait:
            files_ready = all(
                os.path.exists(f"{batch_dir}/prompt{i}_results.json") for i in range(1, 4)
            )
            if files_ready:
                return
            time.sleep(check_interval)
            waited += check_interval
        raise Exception("LLM results not ready in time")

    wait_task = PythonOperator(
        task_id='wait_for_llm_results',
        python_callable=wait_for_llm_results,
    )

    llm_download_tasks = []
    for i in range(1, 4):
        task = PapermillOperator(
            task_id=f'llm_download_prompt{i}',
            input_nb=f'/opt/airflow/notebooks/step3_llm/download_prompt{i}.ipynb',
            output_nb=f'/tmp/download_prompt{i}_{{{{ ts_nodash }}}}.ipynb',
            parameters={'batch_dir': '/opt/airflow/data/llm_batches'},
        )
        llm_download_tasks.append(task)

    # --- STEP 4: Normalize Terms ---
    create_master = PapermillOperator(
        task_id='create_master_files',
        input_nb='/opt/airflow/notebooks/step4_normalize/create_master.ipynb',
        output_nb='/tmp/create_master_{{ ts_nodash }}.ipynb',
        parameters={'input_dir': '/opt/airflow/data/llm_batches', 'output_dir': '/opt/airflow/data/normalized'},
    )

    normalize_terms = PapermillOperator(
        task_id='normalize_terms',
        input_nb='/opt/airflow/notebooks/step4_normalize/normalize_terms.ipynb',
        output_nb='/tmp/normalize_terms_{{ ts_nodash }}.ipynb',
        parameters={'input_dir': '/opt/airflow/data/normalized', 'output_dir': '/opt/airflow/data/final'},
    )

    # --- STEP 5: Store in MongoDB ---
    store_mongo = PapermillOperator(
        task_id='store_in_mongodb',
        input_nb='/opt/airflow/notebooks/step5_store_mongo.ipynb',
        output_nb='/tmp/store_mongo_{{ ts_nodash }}.ipynb',
        parameters={'input_dir': '/opt/airflow/data/final'},
    )

    # --- SET DEPENDENCIES ---
    step1 >> step2 >> llm_submit_tasks >> wait_task >> llm_download_tasks >> create_master >> normalize_terms >> store_mongo