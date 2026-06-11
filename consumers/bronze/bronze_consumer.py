import json
import os
from datetime import datetime

import boto3
from botocore.client import Config
from dotenv import load_dotenv
from kafka import KafkaConsumer


def load_config():
    """
    Carga la configuración desde config/.env.
    """

    load_dotenv(os.getenv("AEMET_ENV_FILE", "config/.env"))

    config = {
        "kafka_bootstrap_servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS"),
        "kafka_topic": os.getenv("KAFKA_TOPIC"),
        "bronze_consumer_group": os.getenv("BRONZE_CONSUMER_GROUP", "bronze-consumer-group"),
        "minio_endpoint": os.getenv("MINIO_ENDPOINT"),
        "minio_access_key": os.getenv("MINIO_ACCESS_KEY"),
        "minio_secret_key": os.getenv("MINIO_SECRET_KEY"),
        "minio_bucket": os.getenv("MINIO_BUCKET"),
    }

    missing = [key for key, value in config.items() if not value]

    if missing:
        raise ValueError(f"Faltan variables en config/.env: {missing}")

    config["kafka_bootstrap_servers"] = config["kafka_bootstrap_servers"].split(",")

    return config


def create_kafka_consumer(config):
    """
    Crea el consumidor de Kafka.

    auto_offset_reset='earliest' significa:
    si este grupo de consumo no tiene offsets previos,
    empezará a leer desde el principio del topic.
    """

    return KafkaConsumer(
        config["kafka_topic"],
        bootstrap_servers=config["kafka_bootstrap_servers"],
        group_id=config["bronze_consumer_group"],
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        consumer_timeout_ms=10000,
    )


def create_s3_client(config):
    """
    Crea cliente S3 compatible con MinIO.
    """

    return boto3.client(
        "s3",
        endpoint_url=config["minio_endpoint"],
        aws_access_key_id=config["minio_access_key"],
        aws_secret_access_key=config["minio_secret_key"],
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def build_bronze_key():
    """
    Construye la ruta del archivo Bronze en formato particionado por fecha.
    """

    now = datetime.now()

    year = now.strftime("%Y")
    month = now.strftime("%m")
    day = now.strftime("%d")
    timestamp = now.strftime("%Y%m%d_%H%M%S")

    return f"bronze/year={year}/month={month}/day={day}/aemet_bronze_{timestamp}.jsonl"


def upload_jsonl_to_minio(s3_client, bucket, key, records):
    """
    Sube registros a MinIO en formato JSON Lines.
    """

    lines = []

    for record in records:
        lines.append(json.dumps(record, ensure_ascii=False))

    body = "\n".join(lines).encode("utf-8")

    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=body,
        ContentType="application/json"
    )


def main():
    config = load_config()

    print("Configuración cargada correctamente.")
    print(f"Kafka topic: {config['kafka_topic']}")
    print(f"Kafka bootstrap servers: {config['kafka_bootstrap_servers']}")
    print(f"Bronze consumer group: {config['bronze_consumer_group']}")
    print(f"MinIO bucket: {config['minio_bucket']}")

    consumer = create_kafka_consumer(config)
    s3_client = create_s3_client(config)

    print("Leyendo mensajes desde Kafka...")

    records = []

    for message in consumer:
        record = message.value

        records.append(record)

        print(
            f"Mensaje leído | "
            f"partition={message.partition} "
            f"offset={message.offset} "
            f"station_id={record.get('station_id')} "
            f"station_name={record.get('station_name')} "
            f"source={record.get('source')}"
        )

    consumer.close()

    if not records:
        print("No se han leído mensajes. No se sube ningún archivo a MinIO.")
        return

    bronze_key = build_bronze_key()

    upload_jsonl_to_minio(
        s3_client=s3_client,
        bucket=config["minio_bucket"],
        key=bronze_key,
        records=records,
    )

    print("Archivo Bronze subido correctamente a MinIO.")
    print(f"Bucket: {config['minio_bucket']}")
    print(f"Key: {bronze_key}")
    print(f"Registros guardados: {len(records)}")


if __name__ == "__main__":
    main()
