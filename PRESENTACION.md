# Presentacion: Music Streaming Data Pipeline
## Proyecto Final — Ingenieria de Datos (MSDS 6012)

> Usar este archivo como guion para armar las diapositivas en PowerPoint.
> Cada [CAPTURA X] indica donde pegar una captura de pantalla.

---

## DIAPOSITIVA 1 — Portada

**Titulo:** Pipeline de Ingenieria de Datos: Music Streaming Platform
**Subtitulo:** Flujo Batch + Near Real-Time con Kafka, PostgreSQL y MariaDB
**Integrantes:** Danny Plaza
**Materia:** MSDS 6012 — Ingenieria de Datos
**Fecha:** Abril 2026

---

## DIAPOSITIVA 2 — Descripcion del problema

**Titulo:** Contexto y objetivo

**Texto:**
- Simular el backend de datos de una plataforma de streaming de musica (tipo Spotify)
- Necesidad de manejar dos tipos de datos:
  - **Historicos (batch):** catalogo de canciones y eventos pasados
  - **En tiempo real (streaming):** reproducciones que ocurren ahora mismo
- El sistema debe integrar multiples fuentes y motores de base de datos

**No requiere captura**

---

## DIAPOSITIVA 3 — Dataset

**Titulo:** Fuente de datos

**Texto:**
- Dataset real: **Spotify Tracks Dataset** (Kaggle)
- 89,740 canciones con atributos: genero, artista, danceability, energia, tempo, popularidad
- Se generaron sinteticamente: 500 usuarios y 10,000 eventos historicos
- Los eventos de streaming son simulados en tiempo real por el producer

[CAPTURA 1] — Abrir el archivo `data/spotify_tracks.csv` en Excel o un editor y mostrar las primeras filas con las columnas (track_id, track_name, artists, track_genre, danceability, energy, etc.)

---

## DIAPOSITIVA 4 — Arquitectura del sistema

**Titulo:** Arquitectura general

**Texto:**
- Esquema estrella con dimensiones en PostgreSQL y hechos en MariaDB
- Dos flujos de datos independientes que convergen en la misma tabla de hechos

```
CSV --> [ETL Batch] --> PostgreSQL (dimensiones)
                   --> MariaDB (hechos, fuente=batch)

[Producer] --> Kafka --> [Consumer] --> MariaDB (hechos, fuente=streaming)
                topic: reproducciones
```

[CAPTURA 2] — Diagrama de arquitectura (puedes dibujar esto en draw.io o PowerPoint con formas y flechas — ver descripcion al final de este archivo)

---

## DIAPOSITIVA 5 — Herramientas utilizadas

**Titulo:** Stack tecnologico

**Tabla:**
| Componente | Herramienta |
|---|---|
| Lenguaje | Python 3.11 |
| Procesamiento batch | pandas |
| Base dimensional | PostgreSQL 15 |
| Base de hechos | MariaDB 10.11 |
| Message broker | Apache Kafka 3.7 |
| Contenedores | Docker Desktop |

[CAPTURA 3] — Ejecutar `docker ps` en CMD y capturar la pantalla mostrando los 3 contenedores en estado "Up": music_postgres, music_mysql, kafka

---

## DIAPOSITIVA 6 — Esquema estrella

**Titulo:** Modelo de datos

**Texto:**
- 5 tablas de dimension en PostgreSQL
- 1 tabla de hechos en MariaDB con campo `fuente` (batch/streaming)

[CAPTURA 4] — Captura del schema_postgres.sql abierto en VS Code o un editor, mostrando las tablas dim_artistas, dim_generos, dim_canciones, dim_usuarios, dim_tiempo

[CAPTURA 5] — Captura del schema_mysql.sql mostrando la tabla hechos_reproducciones con sus columnas

---

## DIAPOSITIVA 7 — Flujo Batch (detalle)

**Titulo:** Implementacion: Flujo Batch

**Texto (pasos):**
1. Leer `spotify_tracks.csv` con pandas (89,740 filas)
2. Cargar dimensiones a PostgreSQL (artistas, generos, canciones, usuarios)
3. Generar 10,000 eventos historicos aleatorios (ultimos 90 dias)
4. Insertar hechos en MariaDB con `fuente='batch'`

[CAPTURA 6] — Captura de la terminal mostrando la salida del `run_batch.py` (el output completo con los 5 pasos y la validacion al final). Asegurate de que se vea:
- "89,740 canciones encontradas"
- "10,000 registros insertados"
- La tabla de validacion con los conteos

---

## DIAPOSITIVA 8 — Flujo Streaming (detalle)

**Titulo:** Implementacion: Flujo Near Real-Time

**Texto (pasos):**
1. `producer.py` lee el catalogo de PostgreSQL y genera eventos aleatorios
2. Publica cada evento en el topic `reproducciones` de Kafka
3. `consumer.py` escucha el topic en tiempo real
4. Por cada mensaje: crea el registro de tiempo en PostgreSQL e inserta el hecho en MariaDB con `fuente='streaming'`

[CAPTURA 7] — Captura mostrando las DOS terminales abiertas simultaneamente:
- Terminal izquierda: consumer.py corriendo, mostrando eventos numerados con timestamp, user_id, song_id
- Terminal derecha: producer.py corriendo, mostrando los eventos que publica
(Puedes hacer una captura de pantalla con las dos ventanas visibles al mismo tiempo)

---

## DIAPOSITIVA 9 — Demostracion: datos en las bases

**Titulo:** Validacion de datos

[CAPTURA 8] — Conectarte a PostgreSQL con DBeaver o TablePlus y mostrar el contenido de una tabla de dimension, por ejemplo `dim_canciones` con las primeras filas. Se deben ver columnas como song_id, track_name, artist_id, genre_id, danceability, energy.

[CAPTURA 9] — En el mismo cliente de base de datos, mostrar la tabla `hechos_reproducciones` de MariaDB con filas de ambas fuentes (batch y streaming). Asegurate de que la columna `fuente` sea visible con valores 'batch' y 'streaming'.

---

## DIAPOSITIVA 10 — Resultados

**Titulo:** Resultados obtenidos

**Tabla:**
| Metrica | Valor |
|---|---|
| Canciones en catalogo | 89,740 |
| Artistas unicos | 17,648 |
| Generos musicales | 113 |
| Usuarios sinteticos | 500 |
| Eventos batch | 10,000 |
| Eventos streaming (demo ~1 min) | ~135 |
| Reproducciones completas | 11.4% |

[CAPTURA 10] — Captura de la seccion de validacion del output de `run_batch.py`, enfocada en el bloque "MySQL — Tabla de hechos" y "Top 5 dispositivos mas usados"

---

## DIAPOSITIVA 11 — Problemas y soluciones

**Titulo:** Desafios encontrados

| Problema | Solucion |
|---|---|
| Imagenes Docker incompatibles con Windows (exec format error) | Cambiar a postgres:15-alpine, mariadb:10.11 y apache/kafka:3.7.0 |
| PostgreSQL rechazaba conexiones del host (pg_hba.conf) | Agregar POSTGRES_HOST_AUTH_METHOD: trust al docker-compose |
| Encoding Windows CP1252 con caracteres especiales | Usar python -X utf8 al ejecutar los scripts |
| SQL multi-statement con comentarios en MySQL | Filtrar lineas de comentario antes de ejecutar cada statement |

**No requiere captura**

---

## DIAPOSITIVA 12 — Conclusiones

**Titulo:** Conclusiones

- Se implemento exitosamente un pipeline con **dos flujos** (batch y streaming) integrados en una misma tabla de hechos
- El **campo `fuente`** permite distinguir el origen de cada evento para analisis posterior
- **Kafka** demostro ser efectivo para desacoplar la generacion del consumo de eventos
- El esquema estrella facilita consultas analiticas sobre los datos de reproduccion
- Docker simplifica el despliegue de multiples servicios en un entorno local

**No requiere captura**

---

## DIAPOSITIVA 13 — Demo en vivo (opcional)

**Titulo:** Demostracion en vivo

Si vas a hacer demo en vivo durante la presentacion, orden sugerido:

1. `docker ps` — mostrar contenedores corriendo
2. `python -X utf8 run_batch.py` — mostrar el batch ejecutandose
3. Abrir dos terminales: consumer y producer — mostrar eventos llegando en tiempo real
4. Mostrar en DBeaver la tabla de hechos con registros de ambas fuentes

---

# LISTA DE CAPTURAS NECESARIAS

Esta es la lista definitiva de capturas que debes tomar con Docker corriendo:

| # | Que capturar | Donde |
|---|---|---|
| 1 | Primeras filas del CSV de Spotify | Excel o editor de texto |
| 2 | Diagrama de arquitectura | Dibujarlo en PowerPoint/draw.io |
| 3 | Output de `docker ps` en CMD | Terminal CMD |
| 4 | Codigo de schema_postgres.sql | VS Code o editor |
| 5 | Codigo de schema_mysql.sql | VS Code o editor |
| 6 | Output completo de `run_batch.py` | Terminal, scroll hasta ver validacion |
| 7 | Dos terminales con producer y consumer corriendo simultaneamente | Pantalla completa |
| 8 | Tabla dim_canciones en DBeaver/TablePlus | Cliente de base de datos |
| 9 | Tabla hechos_reproducciones con columna fuente visible | Cliente de base de datos |
| 10 | Seccion de validacion del output (conteos de MySQL) | Terminal |

---

# DIAGRAMA DE ARQUITECTURA (instrucciones para dibujarlo)

Dibuja en PowerPoint usando formas rectangulares y flechas:

```
[CSV Spotify] ---> [etl_batch.py] ---> [PostgreSQL]
                                        dim_artistas
                                        dim_generos
                                        dim_canciones
                                        dim_usuarios
                                        dim_tiempo

                        |
                        v
                   [MariaDB]
              hechos_reproducciones
              (fuente = 'batch')
                        ^
                        |
[producer.py] --> [Kafka] --> [consumer.py]
(eventos en         topic:
tiempo real)    'reproducciones'
```

Colores sugeridos:
- PostgreSQL: azul
- MariaDB: naranja
- Kafka: negro/gris oscuro
- Scripts Python: verde
- Flechas de datos: gris
