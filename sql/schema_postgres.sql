-- Esquema estrella: dimensiones en PostgreSQL
-- Base de datos: music_streaming

DROP TABLE IF EXISTS dim_canciones CASCADE;
DROP TABLE IF EXISTS dim_artistas CASCADE;
DROP TABLE IF EXISTS dim_generos CASCADE;
DROP TABLE IF EXISTS dim_usuarios CASCADE;
DROP TABLE IF EXISTS dim_tiempo CASCADE;

CREATE TABLE dim_artistas (
    artist_id  SERIAL PRIMARY KEY,
    artist_name VARCHAR(500) UNIQUE NOT NULL
);

CREATE TABLE dim_generos (
    genre_id   SERIAL PRIMARY KEY,
    genre_name VARCHAR(100) UNIQUE NOT NULL
);

CREATE TABLE dim_canciones (
    song_id      VARCHAR(100) PRIMARY KEY,
    track_name   VARCHAR(500) NOT NULL,
    artist_id    INT REFERENCES dim_artistas(artist_id),
    genre_id     INT REFERENCES dim_generos(genre_id),
    duration_ms  INT,
    popularity   INT,
    danceability FLOAT,
    energy       FLOAT,
    tempo        FLOAT,
    explicit     BOOLEAN
);

CREATE TABLE dim_usuarios (
    user_id   VARCHAR(20) PRIMARY KEY,
    username  VARCHAR(100),
    country   VARCHAR(50),
    age_group VARCHAR(20)
);

CREATE TABLE dim_tiempo (
    time_id    SERIAL PRIMARY KEY,
    ts         TIMESTAMP UNIQUE NOT NULL,
    hora       INT,
    dia_semana VARCHAR(20),
    dia        INT,
    mes        INT,
    anio       INT
);
