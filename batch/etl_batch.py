"""
ETL Batch: carga el catálogo Spotify + genera eventos históricos sintéticos.

Flujo:
  CSV (spotify_tracks.csv)
    -> dim_artistas, dim_generos, dim_canciones, dim_usuarios  (PostgreSQL)
    -> dim_tiempo                                               (PostgreSQL)
    -> hechos_reproducciones [fuente='batch']                  (MySQL)
"""
import os
import sys
import random
from datetime import datetime, timedelta

import pandas as pd
import psycopg2
import pymysql

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import POSTGRES, MYSQL, DATA_PATH

# ── Parámetros de generación sintética ────────────────────────────────────────
N_USUARIOS      = 500
N_EVENTOS_BATCH = 10_000
DIAS_HISTORICO  = 90

PAISES      = ["Ecuador", "Colombia", "Peru", "Mexico", "Argentina", "Chile", "España", "USA"]
GRUPOS_EDAD = ["18-24", "25-34", "35-44", "45-54", "55+"]
DISPOSITIVOS = ["mobile", "desktop", "tablet", "smart_tv", "web"]
# ──────────────────────────────────────────────────────────────────────────────


def pg_conn():
    return psycopg2.connect(**POSTGRES)


def my_conn():
    return pymysql.connect(**MYSQL)


# ── Paso 1: leer y limpiar dataset ────────────────────────────────────────────
def leer_dataset(path: str) -> pd.DataFrame:
    df = pd.read_csv(path)
    # el campo artists puede contener varios artistas separados por ";"
    df["artist_name"] = df["artists"].apply(lambda x: str(x).split(";")[0].strip())
    df = df.dropna(subset=["track_id", "track_name", "artist_name", "track_genre"])
    df = df.drop_duplicates(subset="track_id")
    return df


# ── Paso 2: cargar dimensiones en PostgreSQL ──────────────────────────────────
def cargar_dimensiones(df: pd.DataFrame, pg):
    cur = pg.cursor()

    # dim_artistas
    cur.executemany(
        "INSERT INTO dim_artistas (artist_name) VALUES (%s) ON CONFLICT (artist_name) DO NOTHING",
        [(a,) for a in df["artist_name"].unique()],
    )
    pg.commit()
    cur.execute("SELECT artist_id, artist_name FROM dim_artistas")
    artist_map = {name: aid for aid, name in cur.fetchall()}

    # dim_generos
    cur.executemany(
        "INSERT INTO dim_generos (genre_name) VALUES (%s) ON CONFLICT (genre_name) DO NOTHING",
        [(g,) for g in df["track_genre"].unique()],
    )
    pg.commit()
    cur.execute("SELECT genre_id, genre_name FROM dim_generos")
    genre_map = {name: gid for gid, name in cur.fetchall()}

    # dim_canciones
    canciones = []
    for _, row in df.iterrows():
        canciones.append((
            str(row["track_id"]),
            str(row["track_name"])[:500],
            artist_map.get(row["artist_name"]),
            genre_map.get(row["track_genre"]),
            int(row["duration_ms"])   if pd.notna(row.get("duration_ms"))   else None,
            int(row["popularity"])    if pd.notna(row.get("popularity"))    else None,
            float(row["danceability"]) if pd.notna(row.get("danceability")) else None,
            float(row["energy"])      if pd.notna(row.get("energy"))       else None,
            float(row["tempo"])       if pd.notna(row.get("tempo"))        else None,
            bool(row.get("explicit", False)),
        ))

    cur.executemany(
        """
        INSERT INTO dim_canciones
            (song_id, track_name, artist_id, genre_id, duration_ms,
             popularity, danceability, energy, tempo, explicit)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        ON CONFLICT (song_id) DO NOTHING
        """,
        canciones,
    )
    pg.commit()
    cur.close()

    # devuelve lookup song_id -> (artist_id, genre_id, duration_ms)
    song_lookup = {
        row[0]: (row[2], row[3], row[4])
        for row in canciones
        if row[2] is not None and row[3] is not None
    }
    return song_lookup


# ── Paso 3: generar y cargar usuarios sintéticos ──────────────────────────────
def cargar_usuarios(pg) -> list:
    cur = pg.cursor()
    usuarios = [
        (f"USR{i:04d}", f"user_{i}", random.choice(PAISES), random.choice(GRUPOS_EDAD))
        for i in range(1, N_USUARIOS + 1)
    ]
    cur.executemany(
        """
        INSERT INTO dim_usuarios (user_id, username, country, age_group)
        VALUES (%s,%s,%s,%s)
        ON CONFLICT (user_id) DO NOTHING
        """,
        usuarios,
    )
    pg.commit()
    cur.close()
    return [u[0] for u in usuarios]


# ── Paso 4: generar timestamps históricos y cargar dim_tiempo ─────────────────
def cargar_tiempo(timestamps: list, pg) -> dict:
    ahora = datetime.now().replace(microsecond=0)
    tiempo_data = [
        (ts, ts.hour, ts.strftime("%A"), ts.day, ts.month, ts.year)
        for ts in set(timestamps)
    ]
    cur = pg.cursor()
    cur.executemany(
        """
        INSERT INTO dim_tiempo (ts, hora, dia_semana, dia, mes, anio)
        VALUES (%s,%s,%s,%s,%s,%s)
        ON CONFLICT (ts) DO NOTHING
        """,
        tiempo_data,
    )
    pg.commit()
    cur.execute("SELECT time_id, ts FROM dim_tiempo")
    time_map = {row[1]: row[0] for row in cur.fetchall()}
    cur.close()
    return time_map


# ── Paso 5: insertar hechos en MySQL ──────────────────────────────────────────
def cargar_hechos(song_ids, song_lookup, user_ids, time_map, my):
    ahora = datetime.now().replace(microsecond=0)
    timestamps = [
        (ahora - timedelta(
            days=random.randint(0, DIAS_HISTORICO),
            hours=random.randint(0, 23),
            minutes=random.randint(0, 59),
            seconds=random.randint(0, 59),
        )).replace(microsecond=0)
        for _ in range(N_EVENTOS_BATCH)
    ]

    # asegurar que todos los timestamps estén en dim_tiempo
    pg = pg_conn()
    time_map.update(cargar_tiempo(timestamps, pg))
    pg.close()

    hechos = []
    for ts in timestamps:
        sid = random.choice(song_ids)
        aid, gid, dur = song_lookup[sid]
        dur = dur or 210_000
        listened = random.randint(int(dur * 0.1), dur)
        time_id = time_map.get(ts)
        if not time_id:
            continue
        hechos.append((
            random.choice(user_ids),
            sid,
            aid,
            gid,
            time_id,
            listened,
            random.choice(DISPOSITIVOS),
            int(listened >= dur * 0.9),
            "batch",
        ))

    cur = my.cursor()
    cur.executemany(
        """
        INSERT INTO hechos_reproducciones
            (user_id, song_id, artist_id, genre_id, time_id,
             duration_listened_ms, device, completed, fuente)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """,
        hechos,
    )
    my.commit()
    cur.close()
    return len(hechos)


# ── Main ──────────────────────────────────────────────────────────────────────
def main():
    print("=" * 50)
    print("ETL BATCH — Music Streaming Platform")
    print("=" * 50)

    base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    csv_path = os.path.join(base_dir, DATA_PATH)

    print(f"\n[1/5] Leyendo dataset: {csv_path}")
    df = leer_dataset(csv_path)
    print(f"      {len(df):,} canciones encontradas")

    pg = pg_conn()
    my = my_conn()

    print("\n[2/5] Cargando dimensiones (artistas, generos, canciones) -> PostgreSQL")
    song_lookup = cargar_dimensiones(df, pg)
    song_ids = list(song_lookup.keys())
    print(f"      {len(song_ids):,} canciones con artista y género válidos")

    print("\n[3/5] Generando usuarios sintéticos -> PostgreSQL")
    user_ids = cargar_usuarios(pg)
    print(f"      {len(user_ids):,} usuarios generados")

    print("\n[4/5] Cargando dimensión tiempo -> PostgreSQL")
    time_map = cargar_tiempo([], pg)  # se amplía en cargar_hechos

    print(f"\n[5/5] Generando {N_EVENTOS_BATCH:,} eventos históricos -> MySQL")
    total = cargar_hechos(song_ids, song_lookup, user_ids, time_map, my)
    print(f"      {total:,} registros insertados en hechos_reproducciones")

    pg.close()
    my.close()

    print("\n" + "=" * 50)
    print("ETL BATCH completado exitosamente")
    print("=" * 50)


if __name__ == "__main__":
    main()
