import os
import json

from dotenv import load_dotenv
from pymongo import MongoClient


def main():
    load_dotenv("config/.env")

    mongo_uri = os.getenv("MONGO_URI")
    mongo_database = os.getenv("MONGO_DATABASE")
    mongo_collection = os.getenv("MONGO_COLLECTION")

    client = MongoClient(mongo_uri)
    db = client[mongo_database]
    collection = db[mongo_collection]

    total_documents = collection.count_documents({})

    print(f"Documentos en MongoDB Gold: {total_documents}")

    print("\nPrimeros documentos:")

    for document in collection.find({}, {"_id": 0}).limit(5):
        print(json.dumps(document, ensure_ascii=False, indent=2))
        print("-" * 80)

    client.close()


if __name__ == "__main__":
    main()
