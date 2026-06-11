import csv
import json
import math
import os
import time
from pathlib import Path

import requests
from dotenv import load_dotenv


AEMET_ENDPOINT = "https://opendata.aemet.es/opendata/api/observacion/convencional/todas"
CACHE_PATH = Path("config/aemet_observations_cache.json")
OUTPUT_CSV = Path("config/capital_station_mapping.csv")
OUTPUT_JSON = Path("config/capital_station_mapping.json")


CAPITALS = [
    {"province": "Araba/Álava", "capital": "Vitoria-Gasteiz", "lat": 42.8467, "lon": -2.6727},
    {"province": "Albacete", "capital": "Albacete", "lat": 38.9942, "lon": -1.8585},
    {"province": "Alicante", "capital": "Alicante", "lat": 38.3452, "lon": -0.4810},
    {"province": "Almería", "capital": "Almería", "lat": 36.8340, "lon": -2.4637},
    {"province": "Asturias", "capital": "Oviedo", "lat": 43.3619, "lon": -5.8494},
    {"province": "Ávila", "capital": "Ávila", "lat": 40.6565, "lon": -4.6818},
    {"province": "Badajoz", "capital": "Badajoz", "lat": 38.8794, "lon": -6.9707},
    {"province": "Barcelona", "capital": "Barcelona", "lat": 41.3874, "lon": 2.1686},
    {"province": "Burgos", "capital": "Burgos", "lat": 42.3439, "lon": -3.6969},
    {"province": "Cáceres", "capital": "Cáceres", "lat": 39.4753, "lon": -6.3724},
    {"province": "Cádiz", "capital": "Cádiz", "lat": 36.5271, "lon": -6.2886},
    {"province": "Cantabria", "capital": "Santander", "lat": 43.4623, "lon": -3.8099},
    {"province": "Castellón", "capital": "Castellón de la Plana", "lat": 39.9864, "lon": -0.0513},
    {"province": "Ciudad Real", "capital": "Ciudad Real", "lat": 38.9848, "lon": -3.9274},
    {"province": "Córdoba", "capital": "Córdoba", "lat": 37.8882, "lon": -4.7794},
    {"province": "A Coruña", "capital": "A Coruña", "lat": 43.3623, "lon": -8.4115},
    {"province": "Cuenca", "capital": "Cuenca", "lat": 40.0704, "lon": -2.1374},
    {"province": "Girona", "capital": "Girona", "lat": 41.9794, "lon": 2.8214},
    {"province": "Granada", "capital": "Granada", "lat": 37.1773, "lon": -3.5986},
    {"province": "Guadalajara", "capital": "Guadalajara", "lat": 40.6330, "lon": -3.1661},
    {"province": "Gipuzkoa", "capital": "Donostia/San Sebastián", "lat": 43.3183, "lon": -1.9812},
    {"province": "Huelva", "capital": "Huelva", "lat": 37.2614, "lon": -6.9447},
    {"province": "Huesca", "capital": "Huesca", "lat": 42.1401, "lon": -0.4089},
    {"province": "Illes Balears", "capital": "Palma", "lat": 39.5696, "lon": 2.6502},
    {"province": "Jaén", "capital": "Jaén", "lat": 37.7796, "lon": -3.7849},
    {"province": "León", "capital": "León", "lat": 42.5987, "lon": -5.5671},
    {"province": "Lleida", "capital": "Lleida", "lat": 41.6176, "lon": 0.6200},
    {"province": "Lugo", "capital": "Lugo", "lat": 43.0097, "lon": -7.5568},
    {"province": "Madrid", "capital": "Madrid", "lat": 40.4168, "lon": -3.7038},
    {"province": "Málaga", "capital": "Málaga", "lat": 36.7213, "lon": -4.4214},
    {"province": "Murcia", "capital": "Murcia", "lat": 37.9922, "lon": -1.1307},
    {"province": "Navarra", "capital": "Pamplona", "lat": 42.8125, "lon": -1.6458},
    {"province": "Ourense", "capital": "Ourense", "lat": 42.3358, "lon": -7.8639},
    {"province": "Palencia", "capital": "Palencia", "lat": 42.0097, "lon": -4.5288},
    {"province": "Las Palmas", "capital": "Las Palmas de Gran Canaria", "lat": 28.1235, "lon": -15.4363},
    {"province": "Pontevedra", "capital": "Pontevedra", "lat": 42.4310, "lon": -8.6444},
    {"province": "La Rioja", "capital": "Logroño", "lat": 42.4627, "lon": -2.4449},
    {"province": "Salamanca", "capital": "Salamanca", "lat": 40.9701, "lon": -5.6635},
    {"province": "Santa Cruz de Tenerife", "capital": "Santa Cruz de Tenerife", "lat": 28.4636, "lon": -16.2518},
    {"province": "Segovia", "capital": "Segovia", "lat": 40.9429, "lon": -4.1088},
    {"province": "Sevilla", "capital": "Sevilla", "lat": 37.3891, "lon": -5.9845},
    {"province": "Soria", "capital": "Soria", "lat": 41.7666, "lon": -2.4790},
    {"province": "Tarragona", "capital": "Tarragona", "lat": 41.1189, "lon": 1.2445},
    {"province": "Teruel", "capital": "Teruel", "lat": 40.3456, "lon": -1.1065},
    {"province": "Toledo", "capital": "Toledo", "lat": 39.8628, "lon": -4.0273},
    {"province": "Valencia", "capital": "Valencia", "lat": 39.4699, "lon": -0.3763},
    {"province": "Valladolid", "capital": "Valladolid", "lat": 41.6523, "lon": -4.7245},
    {"province": "Bizkaia", "capital": "Bilbao", "lat": 43.2630, "lon": -2.9350},
    {"province": "Zamora", "capital": "Zamora", "lat": 41.5035, "lon": -5.7446},
    {"province": "Zaragoza", "capital": "Zaragoza", "lat": 41.6488, "lon": -0.8891},
]


def safe_get(url, headers=None, timeout=30, max_retries=3, wait_seconds=60):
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


def get_aemet_records(api_key):
    headers = {"api_key": api_key}

    try:
        response = safe_get(AEMET_ENDPOINT, headers=headers)
        metadata = response.json()
        datos_url = metadata["datos"]

        data_response = safe_get(datos_url)
        records = data_response.json()

        CACHE_PATH.write_text(
            json.dumps(records, ensure_ascii=False, indent=2),
            encoding="utf-8"
        )

        print(f"Datos descargados desde AEMET y guardados en cache: {CACHE_PATH}")
        return records

    except Exception as error:
        print(f"No se ha podido consultar AEMET: {error}")

        if CACHE_PATH.exists():
            print(f"Usando cache local: {CACHE_PATH}")
            return json.loads(CACHE_PATH.read_text(encoding="utf-8"))

        raise


def haversine_km(lat1, lon1, lat2, lon2):
    radius_km = 6371.0

    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)

    delta_phi = math.radians(lat2 - lat1)
    delta_lambda = math.radians(lon2 - lon1)

    a = (
        math.sin(delta_phi / 2) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(delta_lambda / 2) ** 2
    )

    c = 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))

    return radius_km * c


def build_latest_station_catalog(records):
    """
    AEMET puede devolver varias observaciones por estación.
    Aquí nos quedamos con la última observación disponible por station_id.
    """

    latest_by_station = {}

    for record in records:
        station_id = record.get("idema")
        station_name = record.get("ubi")
        lat = record.get("lat")
        lon = record.get("lon")
        timestamp = record.get("fint")

        if not station_id or not station_name:
            continue

        if lat is None or lon is None:
            continue

        current = latest_by_station.get(station_id)

        if current is None:
            latest_by_station[station_id] = record
            continue

        current_timestamp = current.get("fint") or ""

        if timestamp and timestamp > current_timestamp:
            latest_by_station[station_id] = record

    return list(latest_by_station.values())


def find_nearest_station(capital, stations):
    best_station = None
    best_distance = None

    for station in stations:
        distance = haversine_km(
            capital["lat"],
            capital["lon"],
            station["lat"],
            station["lon"],
        )

        if best_distance is None or distance < best_distance:
            best_distance = distance
            best_station = station

    return best_station, best_distance


def main():
    load_dotenv("config/.env")

    api_key = os.getenv("AEMET_API_KEY")

    if not api_key:
        raise ValueError("Falta AEMET_API_KEY en config/.env")

    records = get_aemet_records(api_key)
    stations = build_latest_station_catalog(records)

    print(f"Registros AEMET recibidos: {len(records)}")
    print(f"Estaciones únicas con coordenadas: {len(stations)}")
    print()

    mapping = []

    for capital in CAPITALS:
        station, distance_km = find_nearest_station(capital, stations)

        if station is None:
            continue

        row = {
            "province": capital["province"],
            "capital": capital["capital"],
            "capital_lat": capital["lat"],
            "capital_lon": capital["lon"],
            "station_id": station.get("idema"),
            "station_name": station.get("ubi"),
            "station_lat": station.get("lat"),
            "station_lon": station.get("lon"),
            "distance_km": round(distance_km, 2),
            "latest_timestamp": station.get("fint"),
            "latest_temperature": station.get("ta"),
        }

        mapping.append(row)

    with OUTPUT_CSV.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=mapping[0].keys())
        writer.writeheader()
        writer.writerows(mapping)

    OUTPUT_JSON.write_text(
        json.dumps(mapping, ensure_ascii=False, indent=2),
        encoding="utf-8"
    )

    print("Mapping capital → estación AEMET más cercana")
    print("-" * 100)

    for row in mapping:
        print(
            f"{row['province']} | {row['capital']} -> "
            f"{row['station_id']} | {row['station_name']} | "
            f"{row['distance_km']} km | temp={row['latest_temperature']}"
        )

    station_ids = sorted({row["station_id"] for row in mapping})

    print()
    print(f"Archivos generados:")
    print(f"- {OUTPUT_CSV}")
    print(f"- {OUTPUT_JSON}")
    print()
    print("Valor sugerido para config/.env:")
    print(f"AEMET_STATION_IDS={','.join(station_ids)}")
    print()
    print(f"Capitales procesadas: {len(mapping)}")
    print(f"Station IDs únicos: {len(station_ids)}")


if __name__ == "__main__":
    main()
