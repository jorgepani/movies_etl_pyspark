# src/movies_etl/__init__.py

# Exponer las funciones principales del pipeline y normalización
from .movie_pipeline import run_pipeline
from .normalize import normTitle, toInt
from .models import final_schema

# Opcional: Definir la versión del paquete
__version__ = "0.1.0"