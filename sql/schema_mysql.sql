-- Tabla de hechos en MySQL
-- Base de datos: music_streaming

DROP TABLE IF EXISTS hechos_reproducciones;

CREATE TABLE hechos_reproducciones (
    repro_id             BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_id              VARCHAR(20)   NOT NULL,
    song_id              VARCHAR(100)  NOT NULL,
    artist_id            INT           NOT NULL,
    genre_id             INT           NOT NULL,
    time_id              INT           NOT NULL,
    duration_listened_ms INT,
    device               VARCHAR(20),
    completed            TINYINT(1)    DEFAULT 0,
    fuente               ENUM('batch','streaming') DEFAULT 'streaming',
    created_at           TIMESTAMP     DEFAULT CURRENT_TIMESTAMP
);
