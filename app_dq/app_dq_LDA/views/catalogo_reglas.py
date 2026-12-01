"""
VISTA: CATÁLOGO DE REGLAS
=========================
Consulta del catálogo (User: solo lectura) y gestión en bloque (Owner).
"""
import json

import pandas as pd
import streamlit as st

from core.roles import ROLE_OWNER
from core.settings import settings
from services import db_backend
from ui.components import page_header, show_feedback
from ui_logic import catalogo_reglas as logic

DISPLAY_COLUMNS = [
    "validation_id", "rule_id", "table_id", "domain", "Param_columns", "severity",
    "status", "is_active", "owner", "validation_definition",
]

COLUMN_LABELS = {
    "Seleccionar": st.column_config.CheckboxColumn("Seleccionar", default=False),
    "validation_id": "ID de validación",
    "rule_id": "ID de regla",
    "table_id": "ID de tabla",
    "domain": "Dominio",
    "Param_columns": "Columnas",
    "severity": "Severidad",
    "status": "Estado",
    "is_active": "Activa",
    "owner": "Responsable",
    "validation_definition": "Definición técnica",
}


def _render_kpis(df) -> None:
    show_refresh = settings.show_catalog_refresh_button and db_backend.available
    columns = st.columns(4 if show_refresh else 3)
    approved, drafts = logic.count_by_status(df)
    columns[0].metric("Total validaciones", len(df))
    columns[1].metric("Aprobadas", approved)
    columns[2].metric("Borradores", drafts)

    # Botón "Actualizar catálogo": se conserva pero está oculto
    # (activar con Settings.show_catalog_refresh_button = True).
    if show_refresh:
        with columns[3]:
            st.write("")
            if st.button("Actualizar catálogo", use_container_width=True, key="btn_refresh_catalog"):
                logic.refresh_catalog()


def _format_array(value) -> str:
    """Databricks devuelve los ARRAY como texto JSON ('["a","b"]'): se muestran como 'a, b'."""
    if isinstance(value, str) and value.startswith("["):
        try:
            value = json.loads(value)
        except ValueError:
            return value
    if isinstance(value, (list, tuple)):
        return ", ".join(str(v) for v in value if str(v))
    return "" if value is None else str(value)


def _prepare(df: pd.DataFrame) -> pd.DataFrame:
    df_show = df.copy()
    if "Param_columns" in df_show.columns:
        df_show["Param_columns"] = df_show["Param_columns"].apply(_format_array)
    return df_show


def _render_owner(df_show: pd.DataFrame, total: int) -> None:
    st.markdown("##### Gestión de validaciones")
    st.caption("Marque las validaciones para aprobarlas o eliminarlas en bloque. Las validaciones aprobadas no se pueden eliminar.")
    show_feedback()

    s1, s2, s3, _ = st.columns([1.8, 1.4, 1.4, 3.4])
    if s1.button("Marcar no aprobadas", key="btn_sel_drafts"):
        logic.process_quick_select("drafts", df_show)
    if s2.button("Marcar todas", key="btn_sel_all"):
        logic.process_quick_select("all")
    if s3.button("Desmarcar todas", key="btn_desel_all"):
        logic.process_quick_select("none")

    a1, a2, _ = st.columns([2.2, 2.2, 3.6])
    btn_approve = a1.button("Aprobar selección", key="btn_aprobar_action", use_container_width=True)
    btn_delete = a2.button("Eliminar selección", key="btn_eliminar_action", use_container_width=True)

    df_show.insert(0, "Seleccionar", logic.selection_mask(df_show, st.session_state.select_mode))
    visible = ["Seleccionar"] + [c for c in DISPLAY_COLUMNS if c in df_show.columns]
    edited = st.data_editor(
        df_show[visible],
        column_config=COLUMN_LABELS,
        disabled=visible[1:],
        hide_index=True,
        use_container_width=True,
        key=f"editor_owner_{st.session_state.editor_version}",
    )
    selected = edited[edited["Seleccionar"]]
    if not selected.empty:
        st.caption(f"{len(selected)} de {total} validación(es) seleccionada(s).")

    if btn_approve:
        logic.process_approve(selected)
    if btn_delete:
        logic.process_delete(selected)


def render() -> None:
    page_header("Catálogo de reglas", "Repositorio consolidado de validaciones de calidad de datos")

    df = logic.get_validations_data()
    if df is None or df.empty:
        # Sin datos (o sin conexión): se muestra la estructura vacía del catálogo
        df = pd.DataFrame(columns=DISPLAY_COLUMNS)
    _render_kpis(df)
    st.divider()

    df_show = _prepare(df)
    if st.session_state.user_role == ROLE_OWNER:
        _render_owner(df_show, len(df))
    else:
        visible = [c for c in DISPLAY_COLUMNS if c in df_show.columns]
        st.dataframe(df_show[visible], column_config=COLUMN_LABELS, hide_index=True, use_container_width=True)
