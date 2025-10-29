# movies_etl_pyspark/normalize.py

import re
from pyspark.sql.functions import udf, regexp_replace, trim, col, when
from pyspark.sql.types import StringType, IntegerType, LongType, FloatType

# Lógica de limpieza de título (minúsculas, quita puntuación, espacios simples)
def clean_title(title):
    if title is None:
        return None
    # 1. Convertir a minúsculas
    cleaned = title.lower()
    # 2. Quitar puntuación (todo lo que no sea letra, número o espacio)
    cleaned = re.sub(r'[^\w\s]', '', cleaned)
    # 3. Reemplazar múltiples espacios con uno solo y limpiar extremos
    cleaned = re.sub(r'\s+', ' ', cleaned).strip()
    return cleaned

# Registrar la función como UDF en PySpark
normTitle = udf(clean_title, StringType())


# Función para convertir un String a Integer de forma segura
# (PySpark tiene funciones nativas de casting, pero esto simula la UDF de Scala si fuera necesaria una lógica compleja)
def to_int_safe(value):
    if value is None:
        return None
    try:
        # Intenta parsear a entero
        return int(float(value)) if '.' in str(value) else int(value)
    except ValueError:
        # Retorna None si falla la conversión (ej: si es una string vacía o basura)
        return None

# Registrar la función como UDF en PySpark
toInt = udf(to_int_safe, IntegerType())


# Función para convertir String a Long (usado para el Year y Gross)
def to_long_safe(value):
    if value is None:
        return None
    try:
        return int(float(value)) if '.' in str(value) else int(value)
    except ValueError:
        return None

toLong = udf(to_long_safe, LongType())