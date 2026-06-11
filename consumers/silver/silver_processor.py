import json
import os
from datetime import datetime

import boto3
from botocore.client import Config
from dotenv import load_dotenv
from kafka import KafkaProducer


def load_config():
    """
    Carga configuración desde config/.env.
    """

    load_dotenv(os.getenv("AEMET_ENV_FILE", "config/.env"))

    config = {
        "kafka_bootstrap_servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS"),
        "kafka_silver_topic": os.getenv("KAFKA_SILVER_TOPIC", "aemet-silver"),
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


def create_kafka_producer(config):
    """
    Crea un producer de Kafka para enviar registros limpios al topic Silver.
    """

    return KafkaProducer(
        bootstrap_servers=config["kafka_bootstrap_servers"],
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8") if key else None,
    )


def list_bronze_files(s3_client, bucket):
    """
    Lista archivos dentro del prefijo bronze/.
    """

    response = s3_client.list_objects_v2(
        Bucket=bucket,
        Prefix="bronze/"
    )

    objects = response.get("Contents", [])

    return [
        obj["Key"]
        for obj in objects
        if obj["Key"].endswith(".jsonl")
    ]


def read_jsonl_from_minio(s3_client, bucket, key):
    """
    Lee un archivo JSONL desde MinIO y devuelve una lista de registros.
    """

    response = s3_client.get_object(
        Bucket=bucket,
        Key=key
    )

    content = response["Body"].read().decode("utf-8")

    records = []

    for line_number, line in enumerate(content.splitlines(), start=1):
        line = line.strip()

        if not line:
            continue

        try:
            records.append(json.loads(line))
        except json.JSONDecodeError:
            print(f"WARNING: línea inválida en {key}, línea {line_number}. Se ignora.")

    return records


def to_float_or_none(value):
    """
    Convierte un valor a float si es posible. Si no, devuelve None.
    """

    if value is None:
        return None

    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def clean_aemet_record(record):
    """
    Limpia y estandariza un registro procedente de AEMET.

    En Silver ya no guardamos todo el raw_record completo.
    Nos quedamos con campos útiles y más consistentes.
    """

    if record.get("source") != "aemet_opendata":
        return None

    station_id = record.get("station_id")
    timestamp = record.get("timestamp")

    if not station_id or not timestamp:
        return None

    raw_record = record.get("raw_record", {})

    return {
        "station_id": station_id,
        "station_name": record.get("station_name"),
        "timestamp": timestamp,
        "temperature": to_float_or_none(record.get("temperature")),
        "humidity": to_float_or_none(record.get("humidity")),
        "wind_speed": to_float_or_none(record.get("wind_speed")),
        "precipitation": to_float_or_none(record.get("precipitation")),
        "latitude": to_float_or_none(raw_record.get("lat")),
        "longitude": to_float_or_none(raw_record.get("lon")),
        "altitude": to_float_or_none(raw_record.get("alt")),
        "source": "aemet_silver",
        "bronze_ingestion_timestamp": record.get("ingestion_timestamp"),
        "silver_processing_timestamp": datetime.now().isoformat(timespec="seconds"),
    }


def build_silver_key():
    """
    Construye la ruta Silver dentro de MinIO.
    """

    now = datetime.now()

    return (
        f"silver/"
        f"year={now:%Y}/"
        f"month={now:%m}/"
        f"day={now:%d}/"
        f"aemet_silver_{now:%Y%m%d_%H%M%S}.jsonl"
    )


def upload_jsonl_to_minio(s3_client, bucket, key, records):
    """
    Sube registros limpios a MinIO en formato JSONL.
    """

    jsonl_content = "\n".join(
        json.dumps(record, ensure_ascii=False)
        for record in records
    )

    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=jsonl_content.encode("utf-8"),
        ContentType="application/jsonl",
    )


def publish_records_to_kafka(producer, topic, records):
    """
    Publica registros Silver limpios en Kafka.
    """

    for record in records:
        key = record.get("station_id") or "unknown_station"
        producer.send(topic=topic, key=key, value=record)

    producer.flush()


def main():
    config = load_config()
    s3_client = create_s3_client(config)
    kafka_producer = create_kafka_producer(config)
    bucket = config["minio_bucket"]

    print("Buscando archivos Bronze en MinIO...")

    bronze_files = list_bronze_files(s3_client, bucket)

    if not bronze_files:
        print("No se encontraron archivos Bronze. Finalizando.")
        return

    print(f"Archivos Bronze encontrados: {len(bronze_files)}")

    all_clean_records = []
    total_raw_records = 0
    total_filtered_out = 0

    for bronze_key in bronze_files:
        print(f"Leyendo Bronze: {bronze_key}")

        raw_records = read_jsonl_from_minio(
            s3_client=s3_client,
            bucket=bucket,
            key=bronze_key,
        )

        total_raw_records += len(raw_records)

        for record in raw_records:
            clean_record = clean_aemet_record(record)

            if clean_record is None:
                total_filtered_out += 1
                continue

            all_clean_records.append(clean_record)

    if not all_clean_records:
        print("No hay registros válidos para Silver. Finalizando.")
        print(f"Registros leídos: {total_raw_records}")
        print(f"Registros descartados: {total_filtered_out}")
        kafka_producer.close()
        return

    silver_key = build_silver_key()

    upload_jsonl_to_minio(
        s3_client=s3_client,
        bucket=bucket,
        key=silver_key,
        records=all_clean_records,
    )

    publish_records_to_kafka(
        producer=kafka_producer,
        topic=config["kafka_silver_topic"],
        records=all_clean_records,
    )

    kafka_producer.close()

    print("Archivo Silver subido correctamente a MinIO.")
    print(f"Bucket: {bucket}")
    print(f"Key: {silver_key}")
    print(f"Registros Bronze leídos: {total_raw_records}")
    print(f"Registros descartados: {total_filtered_out}")
    print(f"Registros Silver guardados en MinIO: {len(all_clean_records)}")
    print(f"Registros Silver enviados a Kafka topic {config['kafka_silver_topic']}: {len(all_clean_records)}")


if __name__ == "__main__":
    main()
