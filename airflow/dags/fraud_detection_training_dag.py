from airflow import DAG

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

from airflow.exceptions import AirflowException
from datetime import datetime, timedelta
from loguru import logger

# Define default arguments
default_args = {
    "owner": "Olusegun",
    "depends_on_past": False,
    "start_date": datetime(2025, 8, 3),
    # 'execution_timeout': timedelta(minutes=120),
    # 'max_active_runs': 1,
    # 'retries': 1,
    # 'retry_delay': timedelta(minutes=5),
}


def _train_model(**context):
    """Aiflow wrapper for training task"""
    from src.fraud_detection.training import FraudDetectionTraining

    try:
        logger.info("Initializing fraud detection training")
        trainer = FraudDetectionTraining()
        model, precision = trainer.train_model()

        return {"status": "success", "precision": precision}
    except Exception as e:
        logger.error(f"Training failed {str(e)}")
        raise AirflowException(f"Model training failed: {str(e)}")


with DAG(
    dag_id="fraud_detection_training",
    description="Fraud detection model training pipeline",
    schedule="0 3 * * *",
    # start_date=datetime(2025, 8, 1),
    catchup=False,
    tags=["fraud", "ML"],
) as dag:
    validate_environment = BashOperator(
        task_id="validate_environment",
        bash_command="""
            echo "Validating environment..."
            test -f /app/config.yaml &&
            test -f /app/.env &&
            echo "Environment is valid!"
        """,
    )

    training_task = PythonOperator(
        task_id="execute_training",
        python_callable=_train_model,
        # provide_context=True,
    )

    cleanup_task = BashOperator(
        task_id="cleanup_resources",
        bash_command="rm -f /app/tmp/*pkl",
        trigger_rule="all_done",
    )

    validate_environment >> training_task >> cleanup_task

    ## Documentation
    dag.doc_md = """
    ## Fraud Detection Training Pipeline
    
    Daily training of fraud detection model using:
    - Transaction data from Kafka
    - XGBoost classifier with precision optimization
    - MLFLow for experiment tracking
    
    """
