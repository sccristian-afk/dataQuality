"""
VISTA: PROFILING DE DATOS
=========================
Consulta de las métricas de calidad ya calculadas para cada tabla.
Misma pantalla para los perfiles User y Owner.
"""
import pandas as pd
import streamlit as st

from ui.components import page_header
from ui_logic import profiling as logic

_NO_DATA = "—"


def _fmt_int(value) -> str:
    return _NO_DATA if pd.isna(value) else f"{int(value):,}".replace(",", ".")


def _fmt_pct(value) -> str:
    return _NO_DATA if pd.isna(value) else f"{float(value):.2f}%"


def _run_label(run: pd.Series) -> str:
    ts = run.get("executed_at")
    return ts.strftime("%d/%m/%Y %H:%M") if pd.notna(ts) else str(run.get("run_key", ""))


def render() -> None:
    page_header("Profiling de datos", "Métricas de calidad calculadas sobre las tablas de negocio")

    runs = pd.DataFrame(columns=logic.RUN_COLUMNS)
    with st.container(border=True):
        c_table, c_run = st.columns([2, 1])
        with c_table:
            table_name = st.selectbox("Tabla", options=logic.get_available_tables(), key="prof_table_sel")
        runs = logic.get_runs(table_name)
        with c_run:
            run_idx = st.selectbox(
                "Fecha de ejecución",
                options=list(range(len(runs))),
                format_func=lambda i: _run_label(runs.iloc[i]),
                key=f"prof_run_sel_{table_name}",
                placeholder=_NO_DATA,
            )

    run = runs.iloc[run_idx] if run_idx is not None and not runs.empty else pd.Series(dtype=object)
    col_stats = logic.get_column_stats(table_name, run.get("run_key", ""))

    # Resumen de la ejecución seleccionada ---------------------------------------
    st.subheader("Resumen general")
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Filas analizadas", _fmt_int(run.get("total_rows")))
    m2.metric("Columnas", _fmt_int(run.get("total_columns")))
    m3.metric("% nulos global", _fmt_pct(run.get("global_null_pct")))
    with_nulls = int((col_stats["nulos"] > 0).sum()) if not col_stats.empty else None
    m4.metric("Columnas con nulos", _fmt_int(with_nulls))

    # Métricas por columna ------------------------------------------------------
    st.subheader("Métricas por columna")
    st.dataframe(
        col_stats, hide_index=True, use_container_width=True,
        column_config={
            "columna": st.column_config.TextColumn("Columna"),
            "tipo": st.column_config.TextColumn("Tipo de dato"),
            "nulos": st.column_config.NumberColumn("Nulos", format="%d"),
            "null_pct": st.column_config.ProgressColumn("% nulos", format="%.2f%%", min_value=0, max_value=100),
            "unicos": st.column_config.NumberColumn("Valores únicos", format="%d"),
        },
    )

    # Evolución histórica ---------------------------------------------------------
    if len(runs) > 1:
        st.subheader("Evolución del % de nulos")
        evolution = (
            runs.dropna(subset=["executed_at"])
            .sort_values("executed_at")
            .set_index("executed_at")[["global_null_pct"]]
            .rename(columns={"global_null_pct": "% nulos global"})
        )
        st.line_chart(evolution, height=260)
