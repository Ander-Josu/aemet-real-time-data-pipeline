import json
import os
import time
from datetime import datetime

import requests
from dotenv import load_dotenv
from kafka import KafkaProducer


AEMET_ENDPOINT = "https://opendata.aemet.es/opendata/api/observacion/convencional/todas"


def load_config():
    """
    Carga la configuración desde config/.env.
    """

    load_dotenv(os.getenv("AEMET_ENV_FILE", "config/.env"))

    api_key = os.getenv("AEMET_API_KEY")
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
    topic = os.getenv("KAFKA_TOPIC")

    location_filter = os.getenv("AEMET_LOCATION_FILTER", "").strip().upper()

    station_ids_raw = os.getenv("AEMET_STATION_IDS", "").strip()
    station_ids = [
        station_id.strip()
        for station_id in station_ids_raw.split(",")
        if station_id.strip()
    ]

    max_records = int(os.getenv("AEMET_MAX_RECORDS", "1000"))

    if not api_key:
        raise ValueError("Falta AEMET_API_KEY en config/.env")

    if not bootstrap_servers:
        raise ValueError("Falta KAFKA_BOOTSTRAP_SERVERS en config/.env")

    if not topic:
        raise ValueError("Falta KAFKA_TOPIC en config/.env")

    return api_key, bootstrap_servers.split(","), topic, location_filter, station_ids, max_records


def create_kafka_producer(bootstrap_servers):
    """
    Crea el producer de Kafka.
    """

    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8") if key else None,
    )


def safe_get(url, headers=None, timeout=30, max_retries=3, wait_seconds=10):
    """
    Hace una petición GET con control básico de errores.
    """

    last_response = None

    for attempt in range(1, max_retries + 1):
        response = requests.get(url, headers=headers, timeout=timeout)
        last_response = response

        if response.status_code == 429:
            print(f"AEMET devuelve 429 Too Many Requests. Intento {attempt}/{max_retries}.")
            print(f"Esperando {wait_seconds} segundos antes de reintentar...")
            time.sleep(wait_seconds)
            continue

        response.raise_for_status()
        return response

    raise RuntimeError(
        f"No se pudo obtener respuesta válida tras {max_retries} intentos. "
        f"Último status: {last_response.status_code if last_response else 'sin respuesta'}"
    )


def get_aemet_observation_data(api_key):
    """
    Consulta AEMET OpenData.

    La API devuelve primero una respuesta con una URL en el campo 'datos'.
    Después se hace una segunda petición a esa URL para obtener el JSON real.
    """

    headers = {
        "api_key": api_key
    }

    print("Solicitando URL de datos a AEMET...")

    first_response = safe_get(
        AEMET_ENDPOINT,
        headers=headers,
        timeout=30,
        max_retries=3,
        wait_seconds=10
    )

    metadata = first_response.json()

    datos_url = metadata.get("datos")

    if not datos_url:
        raise ValueError(f"La respuesta de AEMET no contiene el campo 'datos': {metadata}")

    print(f"URL de datos recibida: {datos_url}")
    print("Descargando datos reales desde la URL de datos...")

    data_response = safe_get(
        datos_url,
        headers=None,
        timeout=30,
        max_retries=3,
        wait_seconds=10
    )

    return data_response.json()


def filter_records(records, location_filter, station_ids, max_records):
    """
    Filtra los registros de AEMET.

    Prioridad:
    1. Si hay station_ids, filtra por idema.
    2. Si no hay station_ids pero hay location_filter, filtra por nombre de estación.
    3. Si no hay filtros, devuelve los primeros max_records.
    """

    if station_ids:
        filtered_records = [
            record for record in records
            if str(record.get("idema")) in station_ids
        ]
        print(f"Registros tras filtrar por station_id {station_ids}: {len(filtered_records)}")
        return filtered_records[:max_records]

    if location_filter:
        filtered_records = [
            record for record in records
            if location_filter in str(record.get("ubi", "")).upper()
        ]
        print(f"Registros tras filtrar por ubicación '{location_filter}': {len(filtered_records)}")
        return filtered_records[:max_records]

    print(f"Sin filtros. Se usarán los primeros {max_records} registros.")
    return records[:max_records]


def normalize_record(record):
    """
    Normaliza un registro de AEMET a un formato controlado.

    Conservamos también el registro original en raw_record para mantener
    una lógica cercana a la capa Bronze.
    """

    station_id = record.get("idema")
    station_name = record.get("ubi")
    province = record.get("prov")
    timestamp = record.get("fint")

    normalized = {
        "station_id": station_id,
        "station_name": station_name,
        "province": province,
        "timestamp": timestamp,
        "temperature": record.get("ta"),
        "humidity": record.get("hr"),
        "wind_speed": record.get("vv"),
        "precipitation": record.get("prec"),
        "source": "aemet_opendata",
        "ingestion_timestamp": datetime.now().isoformat(timespec="seconds"),
        "raw_record": record,
    }

    return normalized


def main():
    api_key, bootstrap_servers, topic, location_filter, station_ids, max_records = load_config()

    print("Configuración cargada correctamente.")
    print(f"Kafka bootstrap servers: {bootstrap_servers}")
    print(f"Kafka topic: {topic}")

    if station_ids:
        print(f"Filtro de station_id activo: {station_ids}")
    elif location_filter:
        print(f"Filtro de ubicación activo: {location_filter}")
    else:
        print("Sin filtro. Se procesarán las primeras estaciones disponibles.")

    print("Consultando AEMET OpenData...")

    records = get_aemet_observation_data(api_key)

    print(f"Registros recibidos desde AEMET: {len(records)}")

    if not records:
        print("No se recibieron registros desde AEMET. Finalizando.")
        return

    selected_records = filter_records(
        records=records,
        location_filter=location_filter,
        station_ids=station_ids,
        max_records=max_records,
    )

    if not selected_records:
        print("No hay registros que cumplan el filtro. No se enviará nada a Kafka.")
        return

    producer = create_kafka_producer(bootstrap_servers)

    sent_count = 0

    for record in selected_records:
        message = normalize_record(record)
        key = message["station_id"] or "unknown_station"

        producer.send(
            topic=topic,
            key=key,
            value=message
        )

        sent_count += 1

        print(
            f"[{sent_count}] Enviado "
            f"station_id={message['station_id']} "
            f"station_name={message['station_name']} "
            f"province={message['province']} "
            f"timestamp={message['timestamp']} "
            f"temperature={message['temperature']}"
        )

        time.sleep(0.2)

    producer.flush()
    producer.close()

    print(f"Producer AEMET finalizado. Registros enviados: {sent_count}")


if __name__ == "__main__":
    main()
