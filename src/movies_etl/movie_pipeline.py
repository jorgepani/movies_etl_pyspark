# src/movies_etl/movie_pipeline.py

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, coalesce, lit
from .models import (
    critics_schema, audience_schema, box_office_schema, provider3_financials_schema
)
from .normalize import normTitle, toInt # toLong, toInt son las UDF

# --- PROCESADORES DE PROVEEDORES ---

def process_critics_provider(spark: SparkSession, path: str) -> DataFrame:
    """Procesa Critics (P1), limpiando nombres y casteando tipos."""
    df = spark.read.csv(
        f"{path}/critics.csv",
        header=True,
        schema=critics_schema
    )

    return df.select(
        normTitle(col("movie_title")).alias("unified_title"),
        toInt(col("release_year")).alias("year"),
        col("critic_score_percentage").cast("int").alias("critic_score_pct"),
        col("top_critic_score").cast("double").alias("top_critic_score"),
        col("total_critic_reviews_counted").cast("int").alias("total_critic_reviews")
    )


def process_audience_provider(spark: SparkSession, path: str) -> DataFrame:
    """Procesa Audience (P2), incluyendo domestic_gross_p2."""
    df = spark.read.json(
        f"{path}/audience.json",
        multiLine=True, # Para manejar el formato del array JSON
        schema=audience_schema
    )

    return df.select(
        normTitle(col("title")).alias("unified_title"),
        toInt(col("year")).alias("year"),
        col("audience_avg").alias("audience_avg_score"),
        col("audience_count").alias("total_audience_ratings"),
        col("domestic_gross").alias("domestic_gross_p2")
    )


def process_financial_provider(spark: SparkSession, path: str) -> DataFrame:
    """
    Procesa el Proveedor Financiero (P3), que se compone de 3 CSVs
    internamente unidos (BoxDomestic, BoxInternational, Financials).
    (Traducción de processFinancials en Scala)
    """
    join_keys = ["unified_title", "year"]

    # 3a. Domestic Gross (P3a)
    domestic_df = spark.read.csv(
        f"{path}/box_domestic.csv",
        header=True,
        schema=box_office_schema
    ).select(
        normTitle(col("film_name")).alias("unified_title"),
        toInt(col("year_of_release")).alias("year"),
        col("box_office_gross_usd").alias("domestic_gross_p3")
    )

    # 3b. International Gross (P3b)
    international_df = spark.read.csv(
        f"{path}/box_international.csv",
        header=True,
        schema=box_office_schema
    ).select(
        normTitle(col("film_name")).alias("unified_title"),
        toInt(col("year_of_release")).alias("year"),
        col("box_office_gross_usd").alias("international_gross")
    )

    # 3c. Production/Marketing (P3c)
    financials_df = spark.read.csv(
        f"{path}/financials.csv",
        header=True,
        schema=provider3_financials_schema
    ).select(
        normTitle(col("film_name")).alias("unified_title"),
        toInt(col("year_of_release")).alias("year"),
        col("production_budget_usd").alias("production_budget"),
        col("marketing_spend_usd").alias("marketing_spend")
    )

    # Unir las tres fuentes financieras
    return domestic_df \
        .join(international_df, on=join_keys, how="full_outer") \
        .join(financials_df, on=join_keys, how="full_outer")


# --- FUNCIÓN DE ORQUESTACIÓN FINAL ---

def run_pipeline(spark: SparkSession, input_path: str) -> DataFrame:
    """Orquesta la lectura, unión de los 3 proveedores principales (P1, P2, P3)."""

    # 1. Procesar proveedores
    p1_df = process_critics_provider(spark, input_path)
    p2_df = process_audience_provider(spark, input_path)
    p3_df = process_financial_provider(spark, input_path) # El proveedor compuesto

    join_keys = ["unified_title", "year"]

    # 2. Unir los 3 dataframes principales
    combined_df = p1_df \
        .join(p2_df, on=join_keys, how="full_outer") \
        .join(p3_df, on=join_keys, how="full_outer")

    # 3. Aplicar la lógica de COALESCE para Domestic Gross
    unified_gross_df = combined_df \
        .withColumn(
        "domestic_gross",
        coalesce(col("domestic_gross_p2"), col("domestic_gross_p3")) # P2 tiene prioridad
    ) \
        .drop(
        "domestic_gross_p2",
        "domestic_gross_p3"
    )

    # 4. Seleccionar las columnas finales en el orden del modelo unificado
    df_final = unified_gross_df.select(
        # Keys
        col("unified_title"),
        col("year"),
        # P1
        col("critic_score_pct"),
        col("top_critic_score"),
        col("total_critic_reviews"),
        # P2
        col("audience_avg_score"),
        col("total_audience_ratings"),
        # Finance (Unified and P3)
        col("domestic_gross"), # Columna unificada
        col("international_gross"),
        col("production_budget"),
        col("marketing_spend")
    )

    return df_final