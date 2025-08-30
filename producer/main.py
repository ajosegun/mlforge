from datetime import datetime, timedelta, timezone
import os
from confluent_kafka import Producer
from jsonschema import FormatChecker, ValidationError, validate
from loguru import logger
from dotenv import load_dotenv
from faker import Faker
import random
import signal
import json
import time
from typing import Optional, Dict, Any
from pydantic import BaseModel, Field

# -----------------------------------------------------------------------------
# Setup
# -----------------------------------------------------------------------------
load_dotenv(dotenv_path=".env")  # adjust if needed
fake = Faker()

# -----------------------------------------------------------------------------
# Transaction Schema (expanded)
# -----------------------------------------------------------------------------
TRANSACTION_SCHEMA = {
    "type": "object",
    "properties": {
        "transaction_id": {"type": "string"},
        "user_id": {"type": "number", "minimum": 1000, "maximum": 9999},
        "amount": {"type": "number", "minimum": 0.01, "maximum": 100000},
        "currency": {"type": "string", "pattern": "^[A-Z]{3}$"},
        "timestamp": {"type": "string", "format": "date-time"},
        "location": {"type": "string", "pattern": "^[A-Z]{2}$"},
        "merchant": {"type": "string"},
        "merchant_id": {"type": "string"},
        "merchant_category": {"type": "string", "pattern": "^[0-9]{4}$"},
        "channel": {"type": "string", "enum": ["web", "ios", "android"]},
        "device_id": {"type": "string"},
        "user_agent": {"type": "string"},
        "ip_address": {"type": "string"},
        "session_id": {"type": "string"},
        "card_last4": {"type": "string", "pattern": "^[0-9]{4}$"},
        "card_bin": {"type": "string", "pattern": "^[0-9]{6}$"},
        "issuer_country": {"type": "string", "pattern": "^[A-Z]{2}$"},
        "account_age_days": {"type": "number", "minimum": 0},
        "prior_declines_24h": {"type": "number", "minimum": 0},
        "prior_refunds_30d": {"type": "number", "minimum": 0},
        "is_fraud": {"type": "integer", "minimum": 0, "maximum": 1},
        "fraud_pattern": {
            "type": "string",
            "enum": [
                "none",
                "account_takeover",
                "card_testing",
                "merchant_collusion",
                "geo_anomaly",
            ],
        },
        "fraud_reason": {"type": "string"},
    },
    "required": [
        "transaction_id",
        "user_id",
        "amount",
        "currency",
        "timestamp",
        "is_fraud",
        "location",
        "channel",
        "device_id",
        "ip_address",
        "merchant_id",
    ],
}

# -----------------------------------------------------------------------------
# Helper functions for enrichment
# -----------------------------------------------------------------------------
MCC_CODES = [
    "5311",
    "5732",
    "5999",
    "5944",
    "4812",
    "4821",
    "4899",
    "5814",
    "5912",
    "4111",
    "4121",
]
CHANNELS = ["web", "ios", "android"]
USER_AGENTS = [
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/...",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/...",
    "okhttp/4.9.3 Android",
    "CFNetwork iOS",
]


def stable_device_for_user(uid: int) -> str:
    random.seed(uid)
    return f"dev_{uid}_{random.randint(1000, 9999)}"


def merchant_id_from_name(name: str) -> str:
    base = "".join(ch for ch in name.lower() if ch.isalnum())
    return f"m_{base[:10]}_{random.randint(100, 999)}"


def random_card_bin_and_issuer(country: str):
    bins = {
        "US": ["400123", "411111", "510510"],
        "GB": ["400555", "420000", "550000"],
        "NG": ["506099", "539983", "539941"],
    }
    issuer_country = (
        country
        if random.random() < 0.7
        else random.choice(["US", "GB", "NG", "DE", "FR"])
    )
    bin_pool = bins.get(issuer_country, ["411111", "400123", "510510"])
    return random.choice(bin_pool), issuer_country


def pick_country_bias(uid: int) -> str:
    countries = ["US", "GB", "NG", "DE", "FR", "CA", "BR", "IN"]
    random.seed(uid // 7)
    return random.choice(countries)


# -----------------------------------------------------------------------------
# Transaction Producer
# -----------------------------------------------------------------------------
class TransactionProducer:
    def __init__(self):
        self.bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        self.kafka_username = os.getenv("KAFKA_USERNAME")
        self.kafka_password = os.getenv("KAFKA_PASSWORD")
        self.topic = os.getenv("KAFKA_TOPIC", "transactions")
        self.running = False

        self.producer_config = {
            "bootstrap.servers": self.bootstrap_servers,
            "client.id": "transaction-producer",
            "compression.type": "gzip",
            "linger.ms": "5",
            "batch.size": "16384",
        }
        if self.kafka_username and self.kafka_password:
            self.producer_config.update(
                {
                    "security.protocol": "SASL_SSL",
                    "sasl.mechanism": "PLAIN",
                    "sasl.username": self.kafka_username,
                    "sasl.password": self.kafka_password,
                }
            )
        else:
            self.producer_config.update({"security.protocol": "PLAINTEXT"})

        try:
            self.producer = Producer(self.producer_config)
            logger.info("Producer initialized successfully")
        except Exception as e:
            logger.error(f"Failed to init {str(e)}")
            raise e

        self.compromised_users = set(random.sample(range(1000, 9999), 50))
        self.high_risk_merchants = ["QuickCash", "GlobalDigital", "FastMoneyX"]

        signal.signal(signal.SIGINT, self.shutdown)
        signal.signal(signal.SIGTERM, self.shutdown)

    def shutdown(self, signum=None, frame=None):
        if self.running:
            logger.info("Initiating shutdown ...")
            self.running = False
            if self.producer:
                self.producer.flush(timeout=30)
            logger.info("Producer shutdown complete")

    def delivery_report(self, err, msg):
        if err is not None:
            logger.error(f"Message delivery failed: {err}")
        else:
            logger.info(f"Message delivered to {msg.topic()} [{msg.partition()}]")

    def validate_transaction(self, transaction: Dict[str, Any]) -> bool:
        try:
            validate(
                instance=transaction,
                schema=TRANSACTION_SCHEMA,
                format_checker=FormatChecker(),
            )
            return True
        except ValidationError as e:
            logger.error(f"Invalid transaction: {e.message}")
            return False

    def generate_transaction(self) -> Optional[Dict[str, Any]]:
        uid = random.randint(1000, 9999)
        base_country = pick_country_bias(uid)
        amount = round(fake.pyfloat(min_value=0.01, max_value=10000), 2)
        merchant_name = fake.company()
        merchant_id = merchant_id_from_name(merchant_name)
        device_id = stable_device_for_user(uid)
        card_bin, issuer_country = random_card_bin_and_issuer(base_country)

        txn = {
            "transaction_id": fake.uuid4(),
            "user_id": uid,
            "amount": amount,
            "currency": "USD",
            "timestamp": (
                datetime.now(timezone.utc)
                + timedelta(seconds=random.randint(-120, 120))
            ).isoformat(),
            "location": base_country,
            "merchant": merchant_name,
            "merchant_id": merchant_id,
            "merchant_category": random.choice(MCC_CODES),
            "channel": random.choice(CHANNELS),
            "device_id": device_id,
            "user_agent": random.choice(USER_AGENTS),
            "ip_address": fake.ipv4_public(),
            "session_id": fake.uuid4(),
            "card_last4": f"{random.randint(0, 9999):04d}",
            "card_bin": card_bin,
            "issuer_country": issuer_country,
            "account_age_days": random.randint(0, 3650),
            "prior_declines_24h": max(0, int(random.gauss(0.2, 0.6))),
            "prior_refunds_30d": max(0, int(random.gauss(0.1, 0.4))),
            # "is_fraud": 0,
            "fraud_pattern": "",
            "fraud_reason": "",
        }

        # --- Simulate fraud patterns ---
        pattern = None

        # Account takeover
        if uid in self.compromised_users and amount > 500 and random.random() < 0.3:
            pattern = "account_takeover"
            txn["amount"] = round(random.uniform(500, 5000), 2)
            txn["merchant"] = random.choice(self.high_risk_merchants)
            txn["merchant_id"] = merchant_id_from_name(txn["merchant"])
            txn["device_id"] = f"dev_hijacked_{uid}_{random.randint(100, 999)}"
            txn["ip_address"] = fake.ipv4_public()
            txn["fraud_reason"] = "A01_device_change_ip_jump"

        # Card testing
        if not pattern and txn["amount"] < 2.0 and random.random() < 0.25:
            pattern = "card_testing"
            txn["amount"] = round(random.uniform(0.01, 1.99), 2)
            txn["prior_declines_24h"] = random.randint(3, 15)
            txn["fraud_reason"] = "C01_many_small_auths"

        # Merchant collusion
        if (
            not pattern
            and txn["merchant"] in self.high_risk_merchants
            and txn["amount"] > 3000
            and random.random() < 0.25
        ):
            pattern = "merchant_collusion"
            txn["amount"] = round(random.uniform(300, 1500), 2)
            txn["fraud_reason"] = "M01_high_risk_merchant_spike"

        # Geo anomaly
        if not pattern and uid % 500 == 0 and random.random() < 0.1:
            pattern = "geo_anomaly"
            txn["location"] = random.choice(["CN", "RU", "GB"])
            txn["ip_address"] = fake.ipv4_public()
            txn["fraud_reason"] = "G01_impossible_travel"

        # Baseline fraud rate control
        base_flip = random.random() < 0.002
        is_fraud = 1 if pattern or base_flip else 0

        txn["is_fraud"] = is_fraud if random.random() < 0.985 else 0
        txn["fraud_pattern"] = pattern or "none"

        if self.validate_transaction(txn):
            return txn

    def send_transaction(self) -> bool:
        try:
            transaction = self.generate_transaction()
            if not transaction:
                return False
            self.producer.produce(
                self.topic,
                key=transaction["transaction_id"],
                value=json.dumps(transaction),
                callback=self.delivery_report,
            )
            self.producer.poll(0)
            return True
        except Exception as e:
            logger.error(f"Error producing message: {str(e)}")
            return False

    def run_continous_production(self, interval: float = 0.5):
        """Run continuous message production with graceful shutdown"""
        self.running = True
        logger.info(f"Starting producer for topic {self.topic}...")
        try:
            while self.running:
                if self.send_transaction():
                    time.sleep(interval)
        finally:
            self.shutdown()


# -----------------------------------------------------------------------------
# Run script
# -----------------------------------------------------------------------------
if __name__ == "__main__":
    producer = TransactionProducer()
    producer.run_continous_production()
