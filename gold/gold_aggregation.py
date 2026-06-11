import os
import json
from datetime import datetime
from collections import defaultdict

import boto3
from botocore.client import Config
from dotenv import load_dotenv
from kafka import KafkaProducer
from pymongo import MongoClient


# =========================
# CARGA DE CONFIGURACIÓN
# =========================

ENV_FILE = os.getenv("AEMET_ENV_FILE", "config/.env")
load_dotenv(ENV_FILE)

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "aemet")

MONGO_URI = os.getenv("MONGO_URI")
MONGO_DATABASE = os.getenv("MONGO_DATABASE", "aemet_gold")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "station_summary")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
KAFKA_GOLD_TOPIC = os.getenv("KAFKA_GOLD_TOPIC", "aemet-gold")


# =========================
# CLIENTES
# =========================

def get_minio_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def get_mongo_collection():
    client = MongoClient(MONGO_URI)
    db = client[MONGO_DATABASE]
    return db[MONGO_COLLECTION]


def get_kafka_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS.split(","),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: str(k).encode("utf-8"),
    )


# =========================
# LECTURA DE SILVER
# =========================

def list_silver_files(s3):
    response = s3.list_objects_v2(
        Bucket=MINIO_BUCKET,
        Prefix="silver/"
    )

    files = []

    for obj in response.get("Contents", []):
        key = obj["Key"]
        if key.endswith(".jsonl"):
            files.append(key)

    return sorted(files)


def read_jsonl_from_minio(s3, key):
    response = s3.get_object(Bucket=MINIO_BUCKET, Key=key)
    body = response["Body"].read().decode("utf-8")

    records = []

    for line in body.splitlines():
        line = line.strip()
        if not line:
            continue

        try:
            records.append(json.loads(line))
        except json.JSONDecodeError:
            print(f"Línea inválida ignorada en {key}")

    return records


# =========================
# UTILIDADES
# =========================

def to_float(value):
    if value is None:
        return None

    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def normalize_unique_key(record):
    station_id = record.get("station_id")
    timestamp = record.get("timestamp")

    if not station_id or not timestamp:
        return None

    return f"{station_id}__{timestamp}"


def safe_avg(values):
    clean_values = [v for v in values if v is not None]
    if not clean_values:
        return None

    return round(sum(clean_values) / len(clean_values), 2)


def safe_sum(values):
    clean_values = [v for v in values if v is not None]
    if not clean_values:
        return 0.0

    return round(sum(clean_values), 2)


def safe_min(values):
    clean_values = [v for v in values if v is not None]
    if not clean_values:
        return None

    return round(min(clean_values), 2)


def safe_max(values):
    clean_values = [v for v in values if v is not None]
    if not clean_values:
        return None

    return round(max(clean_values), 2)


# =========================
# AGREGACIÓN GOLD
# =========================

def build_gold_documents(records):
    grouped = defaultdict(list)

    for record in records:
        station_id = record.get("station_id")
        if station_id:
            grouped[station_id].append(record)

    gold_documents = []

    for station_id, station_records in grouped.items():
        first = station_records[0]

        temperatures = [to_float(r.get("temperature")) for r in station_records]
        humidities = [to_float(r.get("humidity")) for r in station_records]
        wind_speeds = [to_float(r.get("wind_speed")) for r in station_records]
        precipitations = [to_float(r.get("precipitation")) for r in station_records]

        timestamps = [
            r.get("timestamp")
            for r in station_records
            if r.get("timestamp") is not None
        ]

        latest_timestamp = max(timestamps) if timestamps else None

        document = {
            "station_id": station_id,
            "station_name": first.get("station_name"),
            "record_count": len(station_records),
            "avg_temperature": safe_avg(temperatures),
            "min_temperature": safe_min(temperatures),
            "max_temperature": safe_max(temperatures),
            "avg_humidity": safe_avg(humidities),
            "avg_wind_speed": safe_avg(wind_speeds),
            "total_precipitation": safe_sum(precipitations),
            "latest_observation_timestamp": latest_timestamp,
            "latitude": to_float(first.get("latitude")),
            "longitude": to_float(first.get("longitude")),
            "altitude": to_float(first.get("altitude")),
            "source": "aemet_gold",
            "gold_processing_timestamp": datetime.now().isoformat(timespec="seconds"),
        }

        gold_documents.append(document)

    return sorted(gold_documents, key=lambda x: x["station_id"])


def main():
    print("Buscando archivos Silver en MinIO...")

    s3 = get_minio_client()
    silver_files = list_silver_files(s3)

    print(f"Archivos Silver encontrados: {len(silver_files)}")

    all_records = []

    for key in silver_files:
        print(f"Leyendo Silver: {key}")
        records = read_jsonl_from_minio(s3, key)
        all_records.extend(records)

    print(f"Registros Silver leídos: {len(all_records)}")

    # Deduplicación profesional:
    # una observación queda identificada por estación + timestamp.
    deduplicated = {}

    for record in all_records:
        unique_key = normalize_unique_key(record)

        if unique_key is None:
            continue

        deduplicated[unique_key] = record

    unique_records = list(deduplicated.values())

    print(f"Registros Silver únicos tras deduplicar station_id + timestamp: {len(unique_records)}")
    print(f"Registros duplicados descartados: {len(all_records) - len(unique_records)}")

    gold_documents = build_gold_documents(unique_records)

    collection = get_mongo_collection()
    producer = get_kafka_producer()

    saved_count = 0
    sent_count = 0

    for doc in gold_documents:
        collection.update_one(
            {"station_id": doc["station_id"]},
            {"$set": doc},
            upsert=True
        )
        saved_count += 1

        producer.send(
            KAFKA_GOLD_TOPIC,
            key=doc["station_id"],
            value=doc
        )
        sent_count += 1

    producer.flush()
    producer.close()

    print("Agregaciones Gold guardadas correctamente en MongoDB.")
    print(f"Database: {MONGO_DATABASE}")
    print(f"Collection: {MONGO_COLLECTION}")
    print(f"Documentos guardados/actualizados: {saved_count}")
    print(f"Documentos Gold enviados a Kafka topic {KAFKA_GOLD_TOPIC}: {sent_count}")

    if gold_documents:
        print("\nEjemplo de documento Gold:")
        print(json.dumps(gold_documents[0], indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
