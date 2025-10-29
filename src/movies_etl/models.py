# src/movies_etl/models.py

from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DoubleType, LongType, FloatType
)

# Proveedor 1: CriticAgg (CSV)
critics_schema = StructType([
    StructField("movie_title", StringType(), True),
    StructField("release_year", StringType(), True),
    StructField("critic_score_percentage", StringType(), True),
    StructField("top_critic_score", StringType(), True),
    StructField("total_critic_reviews_counted", StringType(), True)
])

# Proveedor 2: Audience Pulse (JSON)
audience_schema = StructType([
    StructField("title", StringType(), True),
    StructField("year", StringType(), True),
    StructField("audience_avg", DoubleType(), True),
    StructField("audience_count", LongType(), True),
    StructField("domestic_gross", LongType(), True)
])

# Proveedor 3a: BoxOfficeMetrics (Domestic/International)
box_office_schema = StructType([
    StructField("film_name", StringType(), True),
    StructField("year_of_release", StringType(), True),
    StructField("box_office_gross_usd", LongType(), True)
])

# Proveedor 3b: Financials (Presupuesto/Marketing)
provider3_financials_schema = StructType([
    StructField("film_name", StringType(), True),
    StructField("year_of_release", StringType(), True),
    StructField("production_budget_usd", LongType(), True),
    StructField("marketing_spend_usd", LongType(), True)
])


# --- ESQUEMA FINAL UNIFICADO (Refleja el case class UnifiedMovie) ---

# Nota: PySpark no usa 'Option', simplemente define campos como nullables.
final_schema = [
    # Keys
    StructField("unified_title", StringType(), True),
    StructField("year", IntegerType(), True), # Year es nullable en Scala
    # Critics (P1)
    StructField("critic_score_pct", IntegerType(), True),
    StructField("top_critic_score", DoubleType(), True),
    StructField("total_critic_reviews", IntegerType(), True),
    # Audience (P2)
    StructField("audience_avg_score", DoubleType(), True),
    StructField("total_audience_ratings", LongType(), True),
    # Finance (P2 and P3)
    StructField("domestic_gross", LongType(), True),
    StructField("international_gross", LongType(), True),
    StructField("production_budget", LongType(), True),
    StructField("marketing_spend", LongType(), True)
]

unified_movie_schema = StructType(final_schema)