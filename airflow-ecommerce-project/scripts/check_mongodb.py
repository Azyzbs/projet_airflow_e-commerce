from __future__ import annotations

import os
import sys

from pymongo import MongoClient

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://mongo:27017/")
MONGO_DB = "ecommerce_analytics"
MONGO_COLLECTION = "sales_metrics"


def check() -> int:
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        client.admin.command("ping")

        if MONGO_DB not in client.list_database_names():
            print(f"ERREUR : base '{MONGO_DB}' introuvable.")
            return 1

        collection = client[MONGO_DB][MONGO_COLLECTION]
        total = collection.count_documents({})
        if total == 0:
            print(f"ERREUR : collection '{MONGO_COLLECTION}' vide.")
            return 1

        dernier = collection.find_one(sort=[("_id", -1)])
        print(f"OK : {total} document(s) dans {MONGO_DB}.{MONGO_COLLECTION}")
        print("Dernier document :")
        print(f"  execution_date : {dernier.get('execution_date')}")
        print(f"  status         : {dernier.get('status')}")
        print(f"  global_metrics : {dernier.get('global_metrics')}")
        print(f"  quality        : {dernier.get('quality')}")
        return 0
    except Exception as exc:
        print(f"ERREUR de connexion MongoDB : {exc}")
        return 1
    finally:
        client.close()


if __name__ == "__main__":
    sys.exit(check())
