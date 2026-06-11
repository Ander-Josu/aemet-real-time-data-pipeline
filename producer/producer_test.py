import json
import time
from datetime import datetime
from kafka import KafkaProducer


BOOTSTRAP_SERVERS = [
    "localhost:9094",
    "localhost:9095",
    "localhost:9096"
]

TOPIC_NAME = "aemet-bronze"


def create_producer():
    """
    Crea un producer de Kafka.

    bootstrap_servers:
    - Desde fuera de Docker usamos localhost:9094, localhost:9095 y localhost:9096.
    - Estos puertos apuntan a los tres brokers del clúster Kafka.
    """

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8") if key else None
    )

    return producer


def build_test_message(station, province, temperature, humidity):
    """
    Construye un mensaje de prueba con formato similar al que después
    esperamos recibir desde la API de AEMET.
    """

    message = {
        "station": station,
        "province": province,
        "temperature": temperature,
        "humidity": humidity,
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "source": "producer_test"
    }

    return message


def main():
    producer = create_producer()

    test_messages = [
        build_test_message(
            station="MADRID-RETIRO",
            province="Madrid",
            temperature=24.8,
            humidity=40
        ),
        build_test_message(
            station="BILBAO-AEROPUERTO",
            province="Bizkaia",
            temperature=18.7,
            humidity=68
        ),
        build_test_message(
            station="VALENCIA-VIVEROS",
            province="Valencia",
            temperature=26.1,
            humidity=55
        )
    ]

    for message in test_messages:
        key = message["station"]

        producer.send(
            topic=TOPIC_NAME,
            key=key,
            value=message
        )

        print(f"Mensaje enviado a Kafka: {message}")
        time.sleep(1)

    producer.flush()
    producer.close()

    print("Producer finalizado correctamente.")


if __name__ == "__main__":
    main()
