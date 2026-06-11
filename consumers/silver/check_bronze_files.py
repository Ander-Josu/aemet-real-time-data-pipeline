import os

import boto3
from botocore.client import Config
from dotenv import load_dotenv


def create_s3_client():
    load_dotenv("config/.env")

    return boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT"),
        aws_access_key_id=os.getenv("MINIO_ACCESS_KEY"),
        aws_secret_access_key=os.getenv("MINIO_SECRET_KEY"),
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def main():
    load_dotenv("config/.env")

    bucket = os.getenv("MINIO_BUCKET")
    prefix = "bronze/"

    s3_client = create_s3_client()

    response = s3_client.list_objects_v2(
        Bucket=bucket,
        Prefix=prefix
    )

    objects = response.get("Contents", [])

    if not objects:
        print("No se han encontrado archivos Bronze.")
        return

    print("Archivos Bronze encontrados:")

    for obj in objects:
        print(f"- {obj['Key']} | size={obj['Size']} bytes")


if __name__ == "__main__":
    main()
