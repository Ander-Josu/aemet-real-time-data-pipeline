import os

from dotenv import load_dotenv
from pymongo import MongoClient


def main():
    load_dotenv("config/.env")

    mongo_uri = os.getenv("MONGO_URI")
    mongo_database = os.getenv("MONGO_DATABASE")
    mongo_collection = os.getenv("MONGO_COLLECTION")

    if not mongo_uri:
        raise ValueError("Falta MONGO_URI en config/.env")

    if not mongo_database:
        raise ValueError("Falta MONGO_DATABASE en config/.env")

    if not mongo_collection:
        raise ValueError("Falta MONGO_COLLECTION en config/.env")

    client = MongoClient(mongo_uri)

    # Ping para comprobar conexión real
    client.admin.command("ping")

    db = client[mongo_database]
    collection = db[mongo_collection]

    test_document = {
        "check": "mongo_connection_ok"
    }

    result = collection.insert_one(test_document)

    print("Conexión con MongoDB correcta.")
    print(f"Database: {mongo_database}")
    print(f"Collection: {mongo_collection}")
    print(f"Documento de prueba insertado con id: {result.inserted_id}")

    collection.delete_one({"_id": result.inserted_id})
    print("Documento de prueba eliminado correctamente.")

    client.close()


if __name__ == "__main__":
    main()
