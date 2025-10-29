# Contenido actualizado de tests/conftest.py

import pytest
from pyspark.sql import SparkSession
import os
import sys

# La ruta absoluta del proyecto
current_dir = os.path.dirname(os.path.abspath(__file__))
project_root = os.path.join(current_dir, '..')

# Asegura que el Driver (Pytest) pueda encontrar 'movies_etl'
sys.path.insert(0, os.path.join(project_root, 'src'))

pyspark_source_archive = os.path.join(project_root, 'src.zip')

@pytest.fixture(scope="session")
def spark_session():
    if not os.path.exists(pyspark_source_archive):
        print("\nERROR: Archivo 'src.zip' no encontrado.")
        print(f"Por favor, crea el paquete ZIP ejecutando: zip -r src.zip src/")
        raise FileNotFoundError(f"Falta el archivo de distribución: {pyspark_source_archive}")

    spark = SparkSession.builder \
        .appName("MovieETLTest") \
        .master("local[2]") \
        .config("spark.ui.enabled", "false") \
        .config("spark.submit.pyFiles", pyspark_source_archive) \
        .getOrCreate()

    yield spark
    spark.stop()

# Fixture auxiliar para la ruta de datos
@pytest.fixture(scope="session")
def get_input_path():
    """Devuelve la ruta de la carpeta de datos de prueba."""
    return os.path.join(current_dir, 'data')