# movies_etl_pyspark/main.py

import argparse
from pyspark.sql import SparkSession
from movie_pipeline import run_pipeline
import sys
import os

def create_spark_session(app_name: str) -> SparkSession:
    """Crea y configura la SparkSession."""
    return SparkSession.builder \
        .appName(app_name) \
        .master("local[*]") \
        .getOrCreate()

def main():
    # 1. Parsear argumentos de línea de comandos
    parser = argparse.ArgumentParser(description="ETL de películas con PySpark.")
    parser.add_argument("--input", required=True, help="Ruta del directorio de entrada de datos (e.g., data/).")
    parser.add_argument("--output", required=True, help="Ruta del directorio de salida para Parquet.")

    # Si no hay argumentos, ayuda al usuario
    if len(sys.argv) == 1:
        parser.print_help(sys.stderr)
        sys.exit(1)

    args = parser.parse_args()

    # 2. Inicializar Spark
    spark = create_spark_session("MoviesETLPyspark")

    try:
        print(f"Iniciando ETL. Leyendo desde: {args.input}")

        # 3. Ejecutar el pipeline
        df_result = run_pipeline(spark, args.input)

        # 4. Escribir el resultado final
        print(f"Escribiendo resultado en: {args.output}")
        df_result.write \
            .mode("overwrite") \
            .parquet(args.output, partitionBy=["year"])

        print("¡ETL completado con éxito!")

    except Exception as e:
        print(f"ERROR CRÍTICO durante la ejecución del ETL: {e}", file=sys.stderr)
        # Aquí podrías añadir lógica para cerrar la SparkSession si es necesario
        sys.exit(1)
    finally:
        spark.stop()

if __name__ == "__main__":
    main()