import os
from dotenv import load_dotenv


def main():
    load_dotenv("config/.env")

    aemet_api_key = os.getenv("AEMET_API_KEY")
    kafka_bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
    kafka_topic = os.getenv("KAFKA_TOPIC")

    print("Configuración cargada:")
    print(f"AEMET_API_KEY: {'OK' if aemet_api_key and aemet_api_key != 'REPLACE_WITH_YOUR_REAL_API_KEY' else 'NO CONFIGURADA'}")
    print(f"KAFKA_BOOTSTRAP_SERVERS: {kafka_bootstrap_servers}")
    print(f"KAFKA_TOPIC: {kafka_topic}")


if __name__ == "__main__":
    main()
