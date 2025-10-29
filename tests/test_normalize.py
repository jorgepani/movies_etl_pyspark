# tests/test_normalize.py

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
# Importamos la UDF que queremos probar desde nuestro paquete
from movies_etl.normalize import normTitle

# --- Fixture de SparkSession ---
# Esto crea la sesión de Spark una sola vez para todos los tests
@pytest.fixture(scope="session")
def spark_session():
    """Crea una SparkSession para los tests."""
    spark = SparkSession.builder \
        .appName("NormalizeTestPySpark") \
        .master("local[1]") \
        .getOrCreate()
    yield spark
    spark.stop()


def test_norm_title_udf_should_clean_and_normalize_titles(spark_session: SparkSession):
    """
    Prueba que la UDF normTitle limpia y normaliza los títulos correctamente.
    (Traducción de NormalizeSuite.scala)
    """
    # 1. Datos de entrada
    raw_titles = spark_session.createDataFrame(
        [
            ("Inception",),
            ("The Dark Knight,",),
            ("Parasite (2019)",),
            ("Movie - With - Spaces",),
            (None,),
        ],
        ["raw_title"]
    )

    # 2. Resultados esperados
    expected_titles = [
        "inception",
        "the dark knight",
        "parasite 2019",
        "movie with spaces",
        None
    ]

    # 3. Aplicar la UDF
    result_df = raw_titles.withColumn("normalized", normTitle(col("raw_title")))

    # 4. Recolectar y comparar
    # Usamos .rdd.map().collect() para obtener la lista de valores
    result = [row.normalized for row in result_df.collect()]

    assert result == expected_titles