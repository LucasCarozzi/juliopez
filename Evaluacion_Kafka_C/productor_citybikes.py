import json
import requests
from confluent_kafka import Producer

URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"

BROKER = "172.27.1.16:9092"
TOPICO = "bicing_saturacion_LUCAS"

def callback(err, msg):
    if err is not None:
        print("Error:", err)
    else:
        print(
            "Publicado:",
            msg.key().decode("utf-8"),
            "| particion=",
            msg.partition(),
            "| offset=",
            msg.offset()
        )

def main():

    respuesta = requests.get(URL, timeout=20)

    respuesta.raise_for_status()

    estaciones = respuesta.json()[
        "data"
    ][
        "stations"
    ]

    print(
        "Estaciones obtenidas:",
        len(estaciones)
    )

    productor = Producer(
        {
            "bootstrap.servers": BROKER
        }
    )

    for estacion in estaciones:

        station_id = estacion[
            "station_id"
        ]

        productor.produce(
            TOPICO,
            key=str(station_id),
            value=json.dumps(estacion),
            callback=callback
        )

    productor.flush()

    print(
        "Publicacion finalizada"
    )

if __name__ == "__main__":
    main()
