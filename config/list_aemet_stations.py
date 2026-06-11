import os
import sys
import requests
from dotenv import load_dotenv


AEMET_ENDPOINT = "https://opendata.aemet.es/opendata/api/observacion/convencional/todas"


def get_aemet_records(api_key):
    headers = {"api_key": api_key}

    response = requests.get(AEMET_ENDPOINT, headers=headers, timeout=30)
    response.raise_for_status()

    metadata = response.json()
    datos_url = metadata["datos"]

    data_response = requests.get(datos_url, timeout=30)
    data_response.raise_for_status()

    return data_response.json()


def main():
    load_dotenv("config/.env")

    api_key = os.getenv("AEMET_API_KEY")

    if not api_key:
        raise ValueError("Falta AEMET_API_KEY en config/.env")

    search_text = sys.argv[1].upper() if len(sys.argv) > 1 else ""

    records = get_aemet_records(api_key)

    print(f"Registros recibidos desde AEMET: {len(records)}")

    if search_text:
        print(f"Filtro aplicado: {search_text}")
    else:
        print("Sin filtro. Mostrando las primeras 100 estaciones.")

    print()
    print("station_id | station_name | lat | lon | temp")
    print("-" * 80)

    count = 0

    for record in records:
        station_id = record.get("idema")
        station_name = str(record.get("ubi", ""))
        lat = record.get("lat")
        lon = record.get("lon")
        temperature = record.get("ta")

        if search_text and search_text not in station_name.upper():
            continue

        print(f"{station_id} | {station_name} | {lat} | {lon} | {temperature}")

        count += 1

        if not search_text and count >= 100:
            break

    print()
    print(f"Estaciones mostradas: {count}")


if __name__ == "__main__":
    main()
