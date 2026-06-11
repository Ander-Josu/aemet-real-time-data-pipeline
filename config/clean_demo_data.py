import os

import boto3
from botocore.client import Config
from dotenv import load_dotenv
from pymongo import MongoClient


def clean_minio():
    endpoint = os.getenv("MINIO_ENDPOINT")
    access_key = os.getenv("MINIO_ACCESS_KEY")
    secret_key = os.getenv("MINIO_SECRET_KEY")
    bucket = os.getenv("MINIO_BUCKET")

    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )

    response = s3.list_objects_v2(Bucket=bucket)
    objects = response.get("Contents", [])

    if not objects:
        print("MinIO: no hay objetos para borrar.")
        return

    delete_payload = {
        "Objects": [
            {"Key": obj["Key"]}
            for obj in objects
        ]
    }

    s3.delete_objects(
        Bucket=bucket,
        Delete=delete_payload
    )

    print(f"MinIO: objetos borrados: {len(objects)}")


def clean_mongodb():
    mongo_uri = os.getenv("MONGO_URI")
    mongo_database = os.getenv("MONGO_DATABASE")
    mongo_collection = os.getenv("MONGO_COLLECTION")

    client = MongoClient(mongo_uri)
    db = client[mongo_database]
    collection = db[mongo_collection]

    result = collection.delete_many({})

    client.close()

    print(f"MongoDB: documentos borrados: {result.deleted_count}")


def main():
    load_dotenv(os.getenv("AEMET_ENV_FILE", "config/.env"))

    clean_minio()
    clean_mongodb()

    print("Limpieza finalizada.")


if __name__ == "__main__":
    main()
