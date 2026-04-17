# Music Streaming Pipeline — Proyecto Final

Pipeline de ingeniería de datos con flujo **batch** y **near real-time (streaming)** sobre una plataforma ficticia de streaming de música, implementado localmente con Docker.

---

## Arquitectura del sistema

```
FUENTE DE DATOS
  spotify_tracks.csv (89,740 canciones reales de Kaggle)

=== FLUJO BATCH ===
  CSV --> etl_batch.py --> PostgreSQL (dimensiones)
                      --> MySQL/MariaDB (hechos, fuente='batch')

=== FLUJO NEAR REAL-TIME ===
  producer.py --> Apache Kafka --> consumer.py --> PostgreSQL (dim_tiempo)
  (eventos                        topic:                --> MySQL/MariaDB
  sinteticos)                     'reproducciones'           (hechos, fuente='streaming')
```

### Esquema estrella

| Tabla | Motor | Tipo |
|---|---|---|
| `dim_artistas` | PostgreSQL | Dimension |
| `dim_generos` | PostgreSQL | Dimension |
| `dim_canciones` | PostgreSQL | Dimension |
| `dim_usuarios` | PostgreSQL | Dimension |
| `dim_tiempo` | PostgreSQL | Dimension |
| `hechos_reproducciones` | MySQL/MariaDB | Hecho |

---

## Herramientas utilizadas

| Componente | Herramienta | Version |
|---|---|---|
| Lenguaje | Python | 3.11 |
| Procesamiento batch | pandas | 2.x |
| Base de datos dimensional | PostgreSQL | 15-alpine |
| Base de datos de hechos | MariaDB | 10.11 |
| Message broker | Apache Kafka | 3.7.0 |
| Cliente Kafka Python | kafka-python | 2.x |
| Contenedores | Docker Desktop | - |

---

## Dataset

- **Fuente:** [Spotify Tracks Dataset — Kaggle](https://www.kaggle.com/datasets/maharshipandya/-spotify-tracks-dataset)
- **Volumen real:** 89,740 canciones, 113 generos, 17,648 artistas
- **Datos sinteticos:** 500 usuarios y 10,000 eventos historicos generados en Python
- **Streaming:** eventos de reproduccion generados en tiempo real (1 cada 0.5-2 segundos)

---

## Estructura del proyecto

```
Proyecto Final/
|-- docker-compose.yml        # PostgreSQL + MariaDB + Kafka
|-- config.py                 # Credenciales y parametros
|-- requirements.txt          # Dependencias Python
|-- run_batch.py              # Orquestador batch (ejecuta los 3 pasos)
|-- data/
|   +-- spotify_tracks.csv    # Dataset Kaggle
|-- sql/
|   |-- schema_postgres.sql   # Tablas de dimensiones
|   +-- schema_mysql.sql      # Tabla de hechos
|-- scripts/
|   +-- init_db.py            # Crea todas las tablas (paso 1)
|-- batch/
|   |-- etl_batch.py          # Carga historica completa (paso 2)
|   +-- validate_batch.py     # Validacion de resultados (paso 3)
+-- streaming/
    |-- producer.py           # Publica eventos sinteticos en Kafka
    +-- consumer.py           # Consume Kafka y persiste en MySQL
```

---

## Instalacion y ejecucion

### Prerequisitos
- Python 3.9+ con Anaconda
- Docker Desktop instalado y corriendo

### 1. Clonar el repositorio e instalar dependencias

```bash
pip install -r requirements.txt
```

### 2. Levantar los contenedores

```bash
docker-compose up -d
```

Esto levanta tres contenedores:
- `music_postgres` — PostgreSQL en puerto 5432
- `music_mysql` — MariaDB en puerto 3306
- `kafka` — Apache Kafka en puerto 9092

### 3. Ejecutar el pipeline batch completo

```bash
# Windows CMD
set PYTHONUTF8=1
python run_batch.py

# O con flag directo
python -X utf8 run_batch.py
```

Esto ejecuta en orden:
1. `init_db.py` — crea todas las tablas
2. `etl_batch.py` — carga 89,740 canciones y 10,000 eventos historicos
3. `validate_batch.py` — muestra estadisticas de validacion

### 4. Ejecutar el pipeline streaming

Abrir **dos terminales** en la carpeta del proyecto:

**Terminal 1 — Consumer (iniciar primero):**
```bash
python -X utf8 streaming\consumer.py
```

**Terminal 2 — Producer:**
```bash
python -X utf8 streaming\producer.py
```

El producer emite un evento cada 0.5-2 segundos. El consumer lo recibe y lo persiste en MySQL con `fuente='streaming'`.

Detener con `Ctrl+C` en ambas terminales.

---

## Validacion de resultados

### Conteo por fuente

```sql
-- En MySQL/MariaDB
SELECT fuente, COUNT(*) AS total
FROM hechos_reproducciones
GROUP BY fuente;
-- Resultado esperado: batch ~10,000 | streaming > 0
```

### Top generos mas escuchados (batch)

```sql
-- En MySQL/MariaDB — requiere time_id del evento
SELECT device, COUNT(*) AS reproducciones
FROM hechos_reproducciones
GROUP BY device
ORDER BY reproducciones DESC;
```

### Dimensiones cargadas

```sql
-- En PostgreSQL
SELECT 'dim_artistas' AS tabla, COUNT(*) FROM dim_artistas
UNION ALL SELECT 'dim_generos', COUNT(*) FROM dim_generos
UNION ALL SELECT 'dim_canciones', COUNT(*) FROM dim_canciones
UNION ALL SELECT 'dim_usuarios', COUNT(*) FROM dim_usuarios
UNION ALL SELECT 'dim_tiempo', COUNT(*) FROM dim_tiempo;
```

---

## Resultados obtenidos

| Metrica | Valor |
|---|---|
| Canciones en catalogo | 89,740 |
| Artistas | 17,648 |
| Generos musicales | 113 |
| Usuarios sinteticos | 500 |
| Eventos batch generados | 10,000 |
| Eventos streaming (demo) | ~135 |
| Tasa de reproducciones completas | 11.4% |
