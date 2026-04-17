"""
Orquestador del flujo BATCH.

Pasos:
  1. Inicializa esquemas (PostgreSQL + MySQL)
  2. Carga dimensiones y genera eventos históricos
  3. Valida los resultados
"""
import subprocess
import sys
import os

BASE = os.path.dirname(os.path.abspath(__file__))


def paso(n, desc):
    print(f"\n{'='*55}")
    print(f"  PASO {n}: {desc}")
    print(f"{'='*55}")


def run(script):
    result = subprocess.run(
        [sys.executable, script],
        cwd=BASE,
    )
    if result.returncode != 0:
        print(f"\n[ERROR] Falló: {script}")
        sys.exit(result.returncode)


if __name__ == "__main__":
    print("\n" + "="*55)
    print("  PIPELINE BATCH — Music Streaming Platform")
    print("="*55)

    paso(1, "Inicializar esquemas en PostgreSQL y MySQL")
    run(os.path.join(BASE, "scripts", "init_db.py"))

    paso(2, "ETL Batch: cargar dimensiones + hechos históricos")
    run(os.path.join(BASE, "batch", "etl_batch.py"))

    paso(3, "Validación de resultados")
    run(os.path.join(BASE, "batch", "validate_batch.py"))

    print("\n" + "="*55)
    print("  PIPELINE BATCH COMPLETADO")
    print("="*55 + "\n")
