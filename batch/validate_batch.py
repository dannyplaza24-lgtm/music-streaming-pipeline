"""
Validación del flujo batch.
Muestra conteos y métricas clave de las tablas cargadas.
"""
import os
import sys

import psycopg2
import pymysql

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import POSTGRES, MYSQL


def separador(titulo):
    print(f"\n{'-'*50}")
    print(f"  {titulo}")
    print(f"{'-'*50}")


def validar_postgres():
    pg = psycopg2.connect(**POSTGRES)
    cur = pg.cursor()

    separador("PostgreSQL — Dimensiones")

    tablas = ["dim_artistas", "dim_generos", "dim_canciones", "dim_usuarios", "dim_tiempo"]
    for t in tablas:
        cur.execute(f"SELECT COUNT(*) FROM {t}")
        n = cur.fetchone()[0]
        print(f"  {t:<22} {n:>8,} filas")

    separador("Top 5 géneros con más canciones")
    cur.execute("""
        SELECT g.genre_name, COUNT(*) AS canciones
        FROM dim_canciones c
        JOIN dim_generos g ON c.genre_id = g.genre_id
        GROUP BY g.genre_name
        ORDER BY canciones DESC
        LIMIT 5
    """)
    for row in cur.fetchall():
        print(f"  {row[0]:<30} {row[1]:>6,} canciones")

    separador("Distribución de usuarios por país")
    cur.execute("""
        SELECT country, COUNT(*) AS usuarios
        FROM dim_usuarios
        GROUP BY country
        ORDER BY usuarios DESC
    """)
    for row in cur.fetchall():
        print(f"  {row[0]:<20} {row[1]:>6,} usuarios")

    cur.close()
    pg.close()


def validar_mysql():
    my = pymysql.connect(**MYSQL)
    cur = my.cursor()

    separador("MySQL — Tabla de hechos")

    cur.execute("SELECT COUNT(*) FROM hechos_reproducciones")
    total = cur.fetchone()[0]
    print(f"  Total reproducciones:    {total:>8,}")

    cur.execute("SELECT COUNT(*) FROM hechos_reproducciones WHERE fuente='batch'")
    batch = cur.fetchone()[0]
    print(f"  Fuente batch:            {batch:>8,}")

    cur.execute("SELECT COUNT(*) FROM hechos_reproducciones WHERE completed=1")
    completadas = cur.fetchone()[0]
    pct = completadas / total * 100 if total else 0
    print(f"  Reproducciones completas:{completadas:>8,}  ({pct:.1f}%)")

    separador("Top 5 dispositivos más usados")
    cur.execute("""
        SELECT device, COUNT(*) AS reproducciones
        FROM hechos_reproducciones
        GROUP BY device
        ORDER BY reproducciones DESC
        LIMIT 5
    """)
    for row in cur.fetchall():
        print(f"  {row[0]:<20} {row[1]:>8,}")

    separador("Promedio de duración escuchada por dispositivo (ms)")
    cur.execute("""
        SELECT device,
               ROUND(AVG(duration_listened_ms)) AS avg_ms,
               ROUND(AVG(duration_listened_ms)/1000, 1) AS avg_seg
        FROM hechos_reproducciones
        GROUP BY device
        ORDER BY avg_ms DESC
    """)
    for row in cur.fetchall():
        print(f"  {row[0]:<20} {row[1]:>10,} ms  ({row[2]} seg)")

    cur.close()
    my.close()


if __name__ == "__main__":
    print("\n" + "="*50)
    print("  VALIDACIÓN — Flujo Batch")
    print("="*50)

    validar_postgres()
    validar_mysql()

    print("\n" + "="*50)
    print("  Validación completada OK")
    print("="*50 + "\n")
