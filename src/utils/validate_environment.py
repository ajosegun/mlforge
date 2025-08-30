from loguru import logger
import os

from dotenv import load_dotenv
import mlflow
import boto3


def _check_minio_connection(config):
    try:
        s3 = boto3.client(
            "s3",
            endpoint_url=config["mlflow"]["s3_endpoint_url"],
            aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
            aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        )

        buckets = s3.list_buckets()
        bucket_names = [b["Name"] for b in buckets.get("Buckets", [])]
        logger.info(f"Connected to MinIO. Buckets: {bucket_names}")

        mlflow_bucket = config["mlflow"].get("bucket", "mlflow")

        if mlflow_bucket not in bucket_names:
            s3.create_bucket(Bucket=mlflow_bucket)
            logger.info(f"Created missing MLFlow bucket: {mlflow_bucket}")

    except Exception as e:
        logger.error(f"MinIO connection failed: {e}")


def load_config(config_path: str) -> dict:
    try:
        import yaml

        with open(config_path, "r") as f:
            return yaml.safe_load(f)

        logger.info("Configuration loaded successfully")
    except Exception as e:
        logger.error(f"Failed to load configuration {str(e)}")
        raise


def run_validate_environment(config_path: str):
    ## Configure GitPython environment
    # os.environ["GIT_PYTHON_REFRESH"] = "quiet"
    # os.environ["GIT_PYTHON_GIT_EXECUTABLE"] = "/usr/bin/git"

    # Load environment variables from .env
    dotenv_path = "/app/.env" if os.path.exists("/app/.env") else ".env"
    load_dotenv(dotenv_path=dotenv_path)

    # Load configuration file
    config = load_config(config_path)
    os.environ.update(
        {
            "AWS_ACCESS_KEY_ID": os.getenv("AWS_ACCESS_KEY_ID", ""),
            "AWS_SECRET_ACCESS_KEY": os.getenv("AWS_SECRET_ACCESS_KEY", ""),
            "AWS_S3_ENDPOINT_URL": config["mlflow"]["s3_endpoint_url"],
        }
    )

    required_vars = ["KAFKA_BOOTSTRAP_SERVERS", "KAFKA_USERNAME", "KAFKA_PASSWORD"]
    missing = [var for var in required_vars if not os.getenv(var)]
    if missing:
        raise ValueError(f"Missing required environment variables: {missing}")

    _check_minio_connection(config)

    return config
