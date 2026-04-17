"""
Productor Kafka — simula eventos de reproducción en tiempo real.

Lee el catálogo de canciones y usuarios desde PostgreSQL y publica
un evento cada 0.5-2 segundos en el topic 'reproducciones'.
"""
import json
import os
import random
import sys
import time
from datetime import datetime

import psycopg2
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import POSTGRES, KAFKA

DISPOSITIVOS = ["mobile", "desktop", "tablet", "smart_tv", "web"]
INTERVALO_MIN = 0.5   # segundos entre eventos (mínimo)
INTERVALO_MAX = 2.0   # segundos entre eventos (máximo)


def cargar_catalogo():
    """Carga canciones y usuarios desde PostgreSQL una sola vez al arrancar."""
    conn = psycopg2.connect(**POSTGRES)
    cur = conn.cursor()

    cur.execute(
        "SELECT song_id, artist_id, genre_id, duration_ms "
        "FROM dim_canciones "
        "WHERE artist_id IS NOT NULL AND genre_id IS NOT NULL"
    )
    canciones = cur.fetchall()   # (song_id, artist_id, genre_id, duration_ms)

    cur.execute("SELECT user_id FROM dim_usuarios")
    usuarios = [row[0] for row in cur.fetchall()]

    cur.close()
    conn.close()
    return canciones, usuarios


def crear_evento(canciones, usuarios) -> dict:
    song_id, artist_id, genre_id, duration_ms = random.choice(canciones)
    duration_ms = duration_ms or 210_000
    listened = random.randint(int(duration_ms * 0.1), duration_ms)
    return {
        "user_id":              random.choice(usuarios),
        "song_id":              song_id,
        "artist_id":            artist_id,
        "genre_id":             genre_id,
        "duration_listened_ms": listened,
        "completed":            listened >= duration_ms * 0.9,
        "device":               random.choice(DISPOSITIVOS),
        "timestamp":            datetime.now().isoformat(),
    }


def main():
    print("Cargando catálogo desde PostgreSQL...")
    canciones, usuarios = cargar_catalogo()
    print(f"  {len(canciones):,} canciones | {len(usuarios):,} usuarios")

    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA["bootstrap_servers"],
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
    except NoBrokersAvailable:
        print("\n[ERROR] No se pudo conectar a Kafka.")
        print("        Asegúrate de haber ejecutado: docker-compose up -d")
        sys.exit(1)

    topic = KAFKA["topic"]
    print(f"\nPublicando en topic '{topic}'... (Ctrl+C para detener)\n")

    count = 0
    try:
        while True:
            evento = crear_evento(canciones, usuarios)
            producer.send(topic, evento)
            count += 1
            print(
                f"[{count:>5}] {evento['timestamp']}  "
                f"user={evento['user_id']}  "
                f"song={evento['song_id'][:22]:<22}  "
                f"device={evento['device']}"
            )
            time.sleep(random.uniform(INTERVALO_MIN, INTERVALO_MAX))
    except KeyboardInterrupt:
        print(f"\nDetenido. {count} eventos enviados.")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
