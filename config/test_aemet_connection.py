import os
import requests
from dotenv import load_dotenv


AEMET_ENDPOINT = "https://opendata.aemet.es/opendata/api/observacion/convencional/todas"


def main():
    load_dotenv("config/.env")

    api_key = os.getenv("AEMET_API_KEY")

    if not api_key:
        print("ERROR: No se ha encontrado AEMET_API_KEY en config/.env")
        return

    headers = {
        "api_key": api_key
    }

    print("Probando conexión con AEMET...")
    print(f"Endpoint: {AEMET_ENDPOINT}")

    response = requests.get(
        AEMET_ENDPOINT,
        headers=headers,
        timeout=30
    )

    print(f"Status code: {response.status_code}")
    print("Respuesta de AEMET:")
    print(response.text[:1000])

    if response.status_code == 200:
        data = response.json()
        print("\nCampos recibidos:")
        print(data.keys())

        if "datos" in data:
            print("\nURL de datos recibida correctamente:")
            print(data["datos"])

    elif response.status_code == 429:
        print("\nAEMET ha devuelto 429 Too Many Requests.")
        print("Conviene esperar unos minutos antes de volver a probar.")

    else:
        print("\nAEMET ha devuelto un código distinto de 200.")
        print("Revisar mensaje anterior.")


if __name__ == "__main__":
    main()
