# Guion de Presentacion — 4 Personas
## Music Streaming Data Pipeline | MSDS 6012 — Ingenieria de Datos | Abril 2026

| Persona | Diapositivas | Tema |
|---|---|---|
| Persona 1 | 1 — 2 — 3 | Introduccion, contexto y dataset |
| Persona 2 | 4 — 5 — 6 | Arquitectura, stack y modelo de datos |
| Persona 3 | 7 — 8 — 9 | Implementacion batch, streaming y validacion |
| Persona 4 | 10 — 11 — 12 | Resultados, desafios y conclusiones |

---

# PERSONA 1 — Diapositivas 1, 2, 3

## DIAPOSITIVA 1 — Portada

"Buenos dias / buenas tardes. Somos el grupo [X] y hoy vamos a presentar nuestro proyecto final de Ingenieria de Datos. El proyecto se llama **Music Streaming Data Pipeline** y consiste en construir un pipeline de datos completo que simula el backend de una plataforma de streaming de musica, similar a Spotify."

---

## DIAPOSITIVA 2 — Descripcion del problema

"El problema que quisimos resolver fue el siguiente: una plataforma de streaming de musica maneja dos tipos de datos muy diferentes."

"Por un lado tiene datos **historicos** — el catalogo de canciones, los artistas, los generos, y los eventos de reproduccion que ya ocurrieron. Esos datos se procesan en bloque, lo que se conoce como **procesamiento batch**."

"Por otro lado, tiene datos **en tiempo real** — cada vez que un usuario le da play a una cancion, ese evento ocurre ahora mismo y el sistema tiene que capturarlo al instante. Eso es el **procesamiento streaming**."

"El objetivo del proyecto fue construir un sistema que maneje ambos tipos, los integre en un mismo modelo de datos, y permita distinguir de donde vino cada registro."

---

## DIAPOSITIVA 3 — Dataset

"Para construir el pipeline usamos datos reales. El dataset base es el **Spotify Tracks Dataset de Kaggle**, que contiene 89,740 canciones con atributos como genero, artista, danceability, energia, tempo y popularidad."

"Sobre ese catalogo real, generamos sinteticamente 500 usuarios y 10,000 eventos historicos de reproduccion — simulamos 10,000 veces que un usuario escucho una cancion en algun momento de los ultimos 90 dias."

"Los eventos de streaming en tiempo real son generados por un script que simula reproducciones en vivo."

*[Mostrar captura del CSV con las primeras filas]*

"Aqui pueden ver las primeras filas del dataset: cada fila es una cancion con su track_id, nombre, artista, genero y atributos de audio."

---
---

# PERSONA 2 — Diapositivas 4, 5, 6

## DIAPOSITIVA 4 — Arquitectura general

"El sistema tiene dos flujos de datos independientes que convergen en una misma tabla de hechos."

"El **flujo batch** lee el CSV de Spotify, carga las dimensiones en PostgreSQL, y luego inserta 10,000 eventos historicos en MariaDB con el campo fuente igual a 'batch'."

"El **flujo streaming** funciona diferente: un script llamado producer genera eventos sinteticos y los publica en un topic de Apache Kafka. Un segundo script llamado consumer escucha ese topic en tiempo real y por cada mensaje que recibe inserta el hecho en MariaDB con fuente igual a 'streaming'."

"La clave del diseno es que ambos flujos terminan escribiendo en la misma tabla — hechos_reproducciones — y el campo `fuente` nos permite saber el origen de cada registro."

*[Mostrar diagrama de arquitectura]*

---

## DIAPOSITIVA 5 — Stack tecnologico

"Estas son las herramientas que usamos."

"**Python 3.11** fue el lenguaje principal, con **pandas** para el procesamiento batch."

"Para bases de datos usamos dos motores: **PostgreSQL 15** para las tablas de dimension, y **MariaDB 10.11** para la tabla de hechos. MariaDB es un fork open-source de MySQL, completamente compatible en SQL y drivers — la elegimos porque la imagen Docker oficial de MySQL presentaba errores de compatibilidad en Windows, y MariaDB lo resolvio sin cambiar ninguna linea de codigo."

"Para el streaming usamos **Apache Kafka 3.7**, que actua como intermediario entre el producer y el consumer."

"Todo el entorno corre en **Docker Desktop** — con un solo comando levantamos los tres servicios."

*[Mostrar captura de docker ps con los 3 contenedores activos]*

---

## DIAPOSITIVA 6 — Modelo de datos (esquema estrella)

"El modelo de datos sigue un **esquema estrella**."

"Las **5 tablas de dimension** viven en PostgreSQL: dim_artistas, dim_generos, dim_canciones, dim_usuarios y dim_tiempo."

"La **tabla de hechos** — hechos_reproducciones — vive en MariaDB. Cada fila representa una reproduccion e incluye claves foraneas a todas las dimensiones, mas atributos como duracion escuchada, si fue completada, el dispositivo usado, y el campo fuente."

*[Mostrar captura del schema_postgres.sql y del schema_mysql.sql]*

"La separacion de dimensiones y hechos en dos motores distintos fue una decision deliberada para demostrar integracion multi-base de datos, que es uno de los objetivos del curso."

---
---

# PERSONA 3 — Diapositivas 7, 8, 9

## DIAPOSITIVA 7 — Flujo Batch: implementacion

"El flujo batch se ejecuta con un solo comando: `python run_batch.py`. Ese script orquesta tres pasos en secuencia."

"**Paso 1 — Inicializacion:** el script init_db.py se conecta a ambas bases y crea todas las tablas."

"**Paso 2 — ETL:** el script etl_batch.py lee las 89,740 canciones del CSV y las carga en las dimensiones de PostgreSQL. Luego genera 10,000 eventos historicos aleatorios — cada evento asigna un usuario, una cancion, una fecha en los ultimos 90 dias, un dispositivo y una duracion escuchada. Esos eventos se insertan en MariaDB con fuente='batch'."

"**Paso 3 — Validacion:** el script validate_batch.py consulta ambas bases y muestra estadisticas de lo que se cargo."

*[Mostrar captura del output completo de run_batch.py]*

"Aqui pueden ver el output: confirma las 89,740 canciones, los 10,000 registros insertados y los conteos por tabla."

---

## DIAPOSITIVA 8 — Flujo Streaming: implementacion

"El flujo streaming requiere dos terminales corriendo al mismo tiempo."

"**Primero se inicia el consumer**, porque Kafka necesita que haya alguien escuchando antes de que lleguen los mensajes."

"**Luego se inicia el producer.** Este script lee el catalogo desde PostgreSQL, elige un usuario y una cancion aleatorios, construye un evento JSON con timestamp actual, y lo publica en el topic `reproducciones` de Kafka. Hace esto cada 0.5 a 2 segundos."

"**El consumer** recibe cada mensaje, inserta el registro en dim_tiempo de PostgreSQL para guardar el timestamp exacto, y luego inserta el hecho en MariaDB con fuente='streaming'."

*[Mostrar captura de las dos terminales corriendo simultaneamente]*

"Aqui pueden ver las dos terminales: a la izquierda el consumer confirmando cada evento recibido, a la derecha el producer publicando. El flujo es en tiempo real."

---

## DIAPOSITIVA 9 — Validacion de datos

"Una vez corrido el batch y el streaming, verificamos los datos directamente en las bases."

*[Mostrar captura de dim_canciones en DBeaver]*

"En PostgreSQL vemos la tabla dim_canciones con las 89,740 canciones cargadas — cada una con su song_id, nombre, artista, genero y atributos de audio."

*[Mostrar captura de hechos_reproducciones con columna fuente visible]*

"Y en MariaDB vemos la tabla hechos_reproducciones con registros de ambas fuentes. La columna `fuente` muestra claramente cuales vienen del proceso batch y cuales llegaron por Kafka en tiempo real. Esta distincion es lo que nos permite analizar por separado el comportamiento historico versus el comportamiento reciente."

---
---

# PERSONA 4 — Diapositivas 10, 11, 12

## DIAPOSITIVA 10 — Resultados obtenidos

"En cuanto a los resultados, el pipeline proceso exitosamente el siguiente volumen de datos."

"Del dataset real de Kaggle cargamos **89,740 canciones** de **17,648 artistas** en **113 generos musicales**."

"Generamos **500 usuarios sinteticos** y **10,000 eventos historicos** via el flujo batch."

"En una demo de aproximadamente un minuto de streaming se generaron alrededor de **135 eventos en tiempo real**."

"Un dato interesante: la **tasa de reproducciones completas es del 11.4%** — solo 1 de cada 9 eventos simulados llego al final de la cancion, lo cual es consistente con el comportamiento real de usuarios en plataformas de streaming."

*[Mostrar captura de la seccion de validacion del output de run_batch.py]*

---

## DIAPOSITIVA 11 — Desafios encontrados

"Durante el desarrollo encontramos varios problemas tecnicos que vale la pena mencionar porque son situaciones reales en ingenieria de datos."

"**Incompatibilidad de imagenes Docker en Windows.** La imagen oficial de MySQL generaba un error de formato en nuestro entorno — lo resolvimos cambiando a mariadb:10.11."

"**PostgreSQL rechazaba conexiones desde el host.** El problema estaba en la configuracion de autenticacion del contenedor — lo solucionamos con la variable POSTGRES_HOST_AUTH_METHOD: trust en el docker-compose."

"**Problema de encoding en Windows.** Windows usa CP1252 por defecto y los nombres de artistas con caracteres especiales generaban errores. La solucion fue ejecutar Python con el flag -X utf8."

"**SQL multi-statement con comentarios en MySQL.** El driver no podia ejecutar archivos SQL que mezclaban comentarios con statements. Lo resolvimos filtrando las lineas de comentario antes de ejecutar cada statement."

---

## DIAPOSITIVA 12 — Conclusiones

"Como conclusiones:"

"Logramos implementar un pipeline con **dos flujos completamente distintos** — batch y near real-time — que convergen en una misma tabla de hechos. Eso es exactamente lo que hace un sistema de datos real en produccion."

"El **campo `fuente`** es una decision de diseno simple pero poderosa: con una sola columna podemos separar y analizar el comportamiento historico versus el comportamiento en tiempo real."

"**Apache Kafka** demostro su valor principal: desacoplar al producer del consumer. El producer no necesita saber que existe un consumer ni esperar que este disponible."

"El **esquema estrella** facilito las consultas analiticas al mantener las dimensiones normalizadas y la tabla de hechos liviana."

"Y finalmente, **Docker** fue clave para reproducibilidad — cualquier persona puede clonar el repo y levantar el entorno completo con un solo comando."

"Con esto concluimos nuestra presentacion. Quedamos abiertos a preguntas."
