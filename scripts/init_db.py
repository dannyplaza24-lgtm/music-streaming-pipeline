"""
Crea las tablas en PostgreSQL (dimensiones) y MySQL (hechos).
Ejecutar una sola vez antes del ETL batch.
"""
import psycopg2
import pymysql
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import POSTGRES, MYSQL

SQL_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "sql")


def run_postgres():
    conn = psycopg2.connect(**POSTGRES)
    conn.autocommit = True
    cur = conn.cursor()
    with open(os.path.join(SQL_DIR, "schema_postgres.sql"), encoding="utf-8") as f:
        cur.execute(f.read())
    cur.close()
    conn.close()
    print("[OK] Tablas PostgreSQL creadas")


def run_mysql():
    conn = pymysql.connect(**MYSQL)
    cur = conn.cursor()
    with open(os.path.join(SQL_DIR, "schema_mysql.sql"), encoding="utf-8") as f:
        sql = f.read()
    # ejecutar sentencia por sentencia (pymysql no soporta multi-statement por defecto)
    for statement in sql.split(";"):
        # quitar líneas de comentario y espacios
        lines = [l for l in statement.splitlines() if not l.strip().startswith("--")]
        stmt = "\n".join(lines).strip()
        if stmt:
            cur.execute(stmt)
    conn.commit()
    cur.close()
    conn.close()
    print("[OK] Tablas MySQL creadas")


if __name__ == "__main__":
    print("Inicializando base de datos...")
    run_postgres()
    run_mysql()
    print("Listo.")
