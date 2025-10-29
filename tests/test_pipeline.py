# tests/test_pipeline.py

import pytest
import os
from pathlib import Path #I'm making sure this works for windows and macOS
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from movies_etl.movie_pipeline import run_pipeline, process_audience_provider, process_critics_provider
from movies_etl.models import final_schema


# --- Fixture de SparkSession ---
@pytest.fixture(scope="session")
def spark_session():
    """Crea una SparkSession para los tests de integración."""
    spark = SparkSession.builder \
        .appName("PipelineTestPySpark") \
        .master("local[2]") \
        .config("spark.ui.enabled", "false") \
        .getOrCreate()
    yield spark
    spark.stop()


# --- Función auxiliar para obtener la ruta de entrada ---
def get_input_path() -> str:
    """
    Calcula la ruta de los datos de prueba de forma robusta,
    relativa a la ubicación de este archivo de prueba.
    """
    # 1. Obtiene la ruta del archivo de prueba actual (Path(__file__).resolve())
    # 2. sube un directorio (.parent) para llegar a /tests/
    # 3. y luego accede al subdirectorio 'data'
    input_path = Path(__file__).parent / "data"

    if not input_path.is_dir():
        # Lanza un error si la carpeta de datos no existe
        pytest.fail(f"Error: Directorio de entrada no encontrado en: {input_path}")

    # Devuelve la ruta como string (necesario para la función read.csv/json)
    return str(input_path)

# --- Tests de Componentes ---

def test_reads_and_maps_audience_data_correctly(spark_session: SparkSession):
    """Prueba la lógica de process_audience_provider (Proveedor 2)."""
    input_path = get_input_path()

    df = process_audience_provider(spark_session, input_path)

    # 1. Comprobar el conteo de filas
    assert df.count() == 3, "El conteo de filas para Audience debe ser 3"

    # 2. Filtrar la fila clave
    inception_row = df.filter((col("unified_title") == "inception") & (col("year") == 2010)).collect()[0]

    # 3. Comprobar valores mapeados (usando valores esperados del test de Scala)
    # Los valores del test de Scala son: 1500000L y 292576195L
    assert inception_row["total_audience_ratings"] == 1500000, "total_audience_ratings debe coincidir."
    assert inception_row["domestic_gross_p2"] == 292576195, "domestic_gross_p2 debe coincidir."


def test_reads_and_maps_criticagg_data_correctly(spark_session: SparkSession):
    """Prueba la lógica de process_critic_provider (Proveedor 1)."""
    input_path = get_input_path()

    df = process_critics_provider(spark_session, input_path)

    # 1. Comprobar el conteo de filas
    assert df.count() == 3, "El conteo de filas para CriticAgg debe ser 3"

    # 2. Filtrar la fila clave
    inception_row = df.filter((col("unified_title") == "inception") & (col("year") == 2010)).collect()[0]

    # 3. Comprobar el score
    assert inception_row["critic_score_pct"] == 87, "critic_score_pct debe ser 87."


# (Omitimos la traducción de processFinancials ya que requiere un archivo BoxOfficeMetrics que no está incluido,
# pero la lógica sería idéntica a los dos anteriores.)


# --- Test de Integración Total ---

def test_build_unified_should_process_all_providers_and_produce_correct_unified_view(spark_session: SparkSession):
    """Prueba la integración completa y la unificación de métricas."""
    input_path = get_input_path()

    unified_df = run_pipeline(spark_session, input_path)

    # 1. Comprobar el esquema (traducir la comprobación de Scala)
    # En PySpark, comparamos los nombres de las columnas y sus tipos.

    # Esta es una implementación simplificada de la comprobación de esquema de Scala:
    # Asumo que final_schema (de models.py) es el esquema final deseado.
    from movies_etl.models import unified_movie_schema # Usamos el nombre correcto del schema

    assert unified_df.columns == unified_movie_schema.names, "Los nombres de las columnas deben coincidir."

# 2. Comprobar que el esquema COMPLETO (nombres y tipos) coincide
    assert str(unified_df.schema) == str(unified_movie_schema), "Los tipos de las columnas deben coincidir."

    # 2. Comprobar el conteo total
    assert unified_df.count() == 3, "El conteo final de películas unificadas debe ser 3."

    # 3. Filtrar y comprobar los valores unificados
    inception_row = unified_df.filter((col("unified_title") == "inception") & (col("year") == 2010)).collect()[0]

    # Verifica que la lógica de COALESCE funciona: toma 292576195L del P2
    assert inception_row["domestic_gross"] == 292576195, "domestic_gross debe usar el valor unificado correcto (292576195L)."

    # Comprobar otras métricas
    assert inception_row["critic_score_pct"] == 87, "Critic score unificado."
    assert inception_row["total_audience_ratings"] == 1500000, "Ratings unificados."

    assert inception_row["international_gross"] == 535000000, "International Gross unificado."
    assert inception_row["production_budget"] == 160000000, "Production Budget unificado."