"""
CONTROLADOR: PROFILING DE DATOS
===============================
Consulta de los resultados de profiling ya calculados por el proceso de
Databricks y guardados en la tabla de profiling. La aplicación no lanza
cálculos sobre las tablas de negocio: solo lee resultados (ahorro de coste).
Resultados cacheados 5 minutos.
"""
from typing import List

import pandas as pd
import streamlit as st

from core.catalog_metadata import MAESTRO_TABLAS
from services import db_backend
from ui.components import report_error

CACHE_TTL_SECONDS = 300
RUN_COLUMNS = ["run_key", "executed_at", "total_rows", "total_columns", "global_null_pct"]
STAT_COLUMNS = ["columna", "tipo", "nulos", "null_pct", "unicos"]


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def _tables_cached() -> List[str]:
    return db_backend.list_profiled_tables()


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner="Consultando ejecuciones de profiling...")
def _runs_cached(table_name: str) -> pd.DataFrame:
    return db_backend.list_profiling_runs(table_name)


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner="Consultando métricas por columna...")
def _columns_cached(table_name: str, run_key: str) -> pd.DataFrame:
    return db_backend.get_profiling_columns(table_name, run_key)


def get_available_tables() -> List[str]:
    """Tablas con profiling guardado; sin conexión, las tablas maestras."""
    if db_backend.available:
        try:
            tables = _tables_cached()
            if tables:
                return tables
        except Exception as exc:
            report_error("No se ha podido consultar la lista de tablas perfiladas.", exc)
    return [t.technical_name for t in MAESTRO_TABLAS.values()]


def get_runs(table_name: str) -> pd.DataFrame:
    """Ejecuciones guardadas de la tabla (más reciente primero)."""
    if db_backend.available and table_name:
        try:
            return _runs_cached(table_name)
        except Exception as exc:
            report_error(f"No se ha podido consultar el profiling de {table_name}.", exc)
    return pd.DataFrame(columns=RUN_COLUMNS)


def get_column_stats(table_name: str, run_key: str) -> pd.DataFrame:
    """Métricas por columna de una ejecución."""
    if db_backend.available and table_name and run_key:
        try:
            return _columns_cached(table_name, run_key)
        except Exception as exc:
            report_error(f"No se han podido consultar las métricas de {table_name}.", exc)
    return pd.DataFrame(columns=STAT_COLUMNS)
