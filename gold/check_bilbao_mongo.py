import os
import json
from dotenv import load_dotenv
from pymongo import MongoClient


load_dotenv("config/.env")

mongo_uri = os.getenv("MONGO_URI")
mongo_database = os.getenv("MONGO_DATABASE")
mongo_collection = os.getenv("MONGO_COLLECTION")

client = MongoClient(mongo_uri)

db = client[mongo_database]
collection = db[mongo_collection]

doc = collection.find_one(
    {"station_id": "1082"},
    {"_id": 0}
)

if doc:
    print("Bilbao encontrado en MongoDB:")
    print(json.dumps(doc, ensure_ascii=False, indent=2))
else:
    print("Bilbao NO está en MongoDB.")

client.close()
