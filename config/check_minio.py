import os

import boto3
from botocore.client import Config
from dotenv import load_dotenv


def create_s3_client():
    load_dotenv("config/.env")

    endpoint = os.getenv("MINIO_ENDPOINT")
    access_key = os.getenv("MINIO_ACCESS_KEY")
    secret_key = os.getenv("MINIO_SECRET_KEY")

    if not endpoint:
        raise ValueError("Falta MINIO_ENDPOINT en config/.env")

    if not access_key:
        raise ValueError("Falta MINIO_ACCESS_KEY en config/.env")

    if not secret_key:
        raise ValueError("Falta MINIO_SECRET_KEY en config/.env")

    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def main():
    load_dotenv("config/.env")
    bucket_name = os.getenv("MINIO_BUCKET")

    if not bucket_name:
        raise ValueError("Falta MINIO_BUCKET en config/.env")

    s3_client = create_s3_client()

    existing_buckets = s3_client.list_buckets()
    bucket_names = [bucket["Name"] for bucket in existing_buckets.get("Buckets", [])]

    if bucket_name not in bucket_names:
        s3_client.create_bucket(Bucket=bucket_name)
        print(f"Bucket creado: {bucket_name}")
    else:
        print(f"El bucket ya existe: {bucket_name}")

    print("Buckets disponibles:")
    for name in bucket_names:
        print(f"- {name}")

    if bucket_name not in bucket_names:
        print(f"- {bucket_name}")


if __name__ == "__main__":
    main()
