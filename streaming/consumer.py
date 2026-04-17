"""
Consumidor Kafka — recibe eventos de reproducción y los persiste en MySQL.

Por cada mensaje:
  1. Resuelve (o crea) el time_id en dim_tiempo (PostgreSQL)
  2. Inserta el registro en hechos_reproducciones (MySQL) con fuente='streaming'
"""
import json
import os
import sys
from datetime import datetime

import psycopg2
import pymysql
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import POSTGRES, MYSQL, KAFKA


def pg_conn():
    return psycopg2.connect(**POSTGRES)


def my_conn():
    return pymysql.connect(**MYSQL, autocommit=True)


def get_or_create_time_id(pg, ts: datetime) -> int:
    """Devuelve el time_id para el timestamp dado, creándolo si no existe."""
    ts = ts.replace(microsecond=0)
    cur = pg.cursor()
    cur.execute("SELECT time_id FROM dim_tiempo WHERE ts = %s", (ts,))
    row = cur.fetchone()
    if row:
        cur.close()
        return row[0]

    cur.execute(
        """
        INSERT INTO dim_tiempo (ts, hora, dia_semana, dia, mes, anio)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (ts) DO UPDATE SET ts = EXCLUDED.ts
        RETURNING time_id
        """,
        (ts, ts.hour, ts.strftime("%A"), ts.day, ts.month, ts.year),
    )
    pg.commit()
    time_id = cur.fetchone()[0]
    cur.close()
    return time_id


def insertar_hecho(cur_my, evento: dict, time_id: int):
    cur_my.execute(
        """
        INSERT INTO hechos_reproducciones
            (user_id, song_id, artist_id, genre_id, time_id,
             duration_listened_ms, device, completed, fuente)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'streaming')
        """,
        (
            evento["user_id"],
            evento["song_id"],
            evento["artist_id"],
            evento["genre_id"],
            time_id,
            evento["duration_listened_ms"],
            evento["device"],
            int(evento["completed"]),
        ),
    )


def main():
    try:
        consumer = KafkaConsumer(
            KAFKA["topic"],
            bootstrap_servers=KAFKA["bootstrap_servers"],
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            auto_offset_reset="latest",
            group_id="music-consumer-group",
        )
    except NoBrokersAvailable:
        print("\n[ERROR] No se pudo conectar a Kafka.")
        print("        Asegúrate de haber ejecutado: docker-compose up -d")
        sys.exit(1)

    pg = pg_conn()
    my = my_conn()
    cur_my = my.cursor()

    topic = KAFKA["topic"]
    print(f"Escuchando topic '{topic}'... (Ctrl+C para detener)\n")

    count = 0
    try:
        for msg in consumer:
            evento = msg.value
            ts = datetime.fromisoformat(evento["timestamp"])
            time_id = get_or_create_time_id(pg, ts)
            insertar_hecho(cur_my, evento, time_id)
            count += 1
            print(
                f"[{count:>5}] {ts.strftime('%H:%M:%S')}  "
                f"user={evento['user_id']}  "
                f"song={evento['song_id'][:22]:<22}  "
                f"fuente=streaming  ✓"
            )
    except KeyboardInterrupt:
        print(f"\nDetenido. {count} eventos procesados.")
    finally:
        cur_my.close()
        my.close()
        pg.close()
        consumer.close()


if __name__ == "__main__":
    main()
