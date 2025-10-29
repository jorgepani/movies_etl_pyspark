# dags/movies_etl_pyspark_dag.py

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from datetime import datetime

with DAG(
        dag_id="movies_etl_pyspark", # Nuevo ID, refleja el cambio de lenguaje
        start_date=datetime(2025, 10, 1),
        schedule="@daily",
        catchup=False,
        # Tags opcionales:
        tags=["pyspark", "etl", "movies"]
) as dag:

    spark_job = SparkSubmitOperator(
        task_id="spark_etl_python",

        # --- CAMBIOS CLAVE RESPECTO AL DAG DE SCALA ---

        # 1. APPLICATION: Ruta al script Python principal (main.py)
        #    Debe apuntar a la ubicación donde está el paquete 'movies_etl'
        application="/opt/pyspark_jobs/movies_etl/main.py",

        # 2. APPLICATION ARGS: Parámetros del script PySpark (main.py)
        #    Son idénticos a los que usabas en Scala
        application_args=["--input", "/opt/data", "--output", "/opt/out"],

        # 3. ELIMINACIÓN: Se elimina 'java_class' (es específico de Scala/Java JARs)
        # 4. CONF: Se mantienen las configuraciones de Spark
        conf={"spark.sql.shuffle.partitions": "200"},

        # --- FIN CAMBIOS CLAVE ---

        # Si tu código PySpark tiene dependencias locales (como models.py y normalize.py),
        # DEBES empaquetar tu paquete 'src' en un zip y pasarlo aquí:
        # files="/opt/pyspark_jobs/movies_etl/src.zip"
    )