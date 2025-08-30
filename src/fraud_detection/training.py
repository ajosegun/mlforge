from loguru import logger
import os

from dotenv import load_dotenv
import mlflow
import boto3
from src.utils.validate_environment import run_validate_environment


logger.add(
    "./fraud_detection_model.log", rotation="10 MB", retention="10 days", level="INFO"
)


class FraudDetectionTraining:
    def __init__(self, config_path="/app/config.yaml"):
        # Configure GitPython environment
        os.environ["GIT_PYTHON_REFRESH"] = "quiet"
        os.environ["GIT_PYTHON_GIT_EXECUTABLE"] = "/usr/bin/git"

        # # Load environment variables from .env
        # dotenv_path = "/app/.env" if os.path.exists("/app/.env") else ".env"
        # load_dotenv(dotenv_path=dotenv_path)

        # # Load configuration file
        # self.config = self._load_config(config_path)
        # os.environ.update(
        #     {
        #         "AWS_ACCESS_KEY_ID": os.getenv("AWS_ACCESS_KEY_ID", ""),
        #         "AWS_SECRET_ACCESS_KEY": os.getenv("AWS_SECRET_ACCESS_KEY", ""),
        #         "AWS_S3_ENDPOINT_URL": self.config["mlflow"]["s3_endpoint_url"],
        #     }
        # )

        # self._validate_environment()

        self.config = run_validate_environment()

        mlflow.set_tracking_uri(self.config["mlflow"]["tracking_uri"])
        mlflow.set_experiment(self.config["mlflow"]["experiment_name"])

    def train_model(self):
        ## 1. read data from kafka
        ## 2. Feature Engineering
        ## 3. Split into Train and Test dat
        ## 4. Log model and artificats in MLFlow
        ### 4.1 Compare model before promoting to prod (based on precision / accuracy)
        ## 5. Preprocessing pipeline
        ### 5. Categorical endocing using ordinal encoder, class imbalance,  xgboost classfier
        ## 6. hyberperarmete tuning - Randomizd search cv, f beta scoring
        ## 7. Optimise the threshold based on the dataset - anything above the threshold is fraud etc

        model = "mymodel.pkl"
        precision = 1.0
        return model, precision
