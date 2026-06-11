import os
import requests
from dotenv import load_dotenv


AEMET_ENDPOINT = "https://opendata.aemet.es/opendata/api/observacion/convencional/todas"

SEARCH_TERMS = [
    "BILBAO",
    "MADRID",
    "BARCELONA",
    "SEVILLA",
    "CORUÑA",
    "A CORUÑA",
    "VALENCIA",
]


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

    records = get_aemet_records(api_key)

    print(f"Registros recibidos desde AEMET: {len(records)}")
    print()

    seen = set()

    for term in SEARCH_TERMS:
        print("=" * 90)
        print(f"Búsqueda: {term}")
        print("=" * 90)

        matches = []

        for record in records:
            station_id = record.get("idema")
            station_name = str(record.get("ubi", ""))
            station_name_upper = station_name.upper()

            if term in station_name_upper:
                key = (station_id, station_name)

                if key in seen:
                    continue

                seen.add(key)

                matches.append({
                    "station_id": station_id,
                    "station_name": station_name,
                    "lat": record.get("lat"),
                    "lon": record.get("lon"),
                    "temperature": record.get("ta"),
                })

        if not matches:
            print("Sin coincidencias.")
        else:
            for match in matches:
                print(
                    f"{match['station_id']} | "
                    f"{match['station_name']} | "
                    f"lat={match['lat']} | "
                    f"lon={match['lon']} | "
                    f"temp={match['temperature']}"
                )

        print()


if __name__ == "__main__":
    main()
