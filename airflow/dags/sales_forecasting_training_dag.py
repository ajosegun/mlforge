import os
from airflow.decorators import dag, task

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

from airflow.exceptions import AirflowException
from datetime import datetime, timedelta
from loguru import logger

import pandas as pd

from src.utils.validate_environment import load_config


# from ml_models.train_models import ModelTrainer
# from utils.mlflow_utils import MLflowManager
# from data_validation.validators import DataValidator


default_args = {
    "owner": "data-team",
    "depends_on_past": False,
    "start_date": datetime(2025, 7, 22),
    "email_on_failure": True,
    # "email_on_retry": False,
    # "email": ["admin@example.com"],
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


@dag(
    schedule="@weekly",
    start_date=datetime(2025, 8, 29),
    catchup=False,
    default_args=default_args,
    description="Train sales forecasting models",
    tags=["ml", "training", "sales"],
)
def sales_forecast_training():
    @task()
    def validate_environment():
        """Validate environment variables and MinIO connection"""
        config = load_config("/app/sales_forecasting.yaml")
        ## TODO : Validate config
        if not config.get("mlflow"):
            raise ValueError("mlflow configuration is missing")

        return config

    @task()
    def extract_data_task(config):
        from src.utils.data_generator import RealisticSalesDataGenerator

        data_output_dir = "/tmp/sales_data"
        data_output_dir = config["mlflow"]["data_location"]
        generator = RealisticSalesDataGenerator(
            start_date="2021-01-01", end_date="2021-12-31"
        )
        logger.info("Generating realistic sales data...")
        file_paths = generator.generate_sales_data(output_dir=data_output_dir)
        total_files = sum(len(paths) for paths in file_paths.values())
        print(f"Generated {total_files} files:")
        for data_type, paths in file_paths.items():
            print(f"  - {data_type}: {len(paths)} files")
        return {
            "data_output_dir": data_output_dir,
            "file_paths": file_paths,
            "total_files": total_files,
        }
