"""
CONTROLADOR: CATÁLOGO DE REGLAS
===============================
Consulta (cacheada) del catálogo, selección rápida y acciones de gobierno
(aprobación y borrado de borradores) reservadas al perfil Owner.
"""
from typing import List, Optional

import pandas as pd
import streamlit as st

from core.catalog_metadata import STATUS_APPROVED
from core.roles import ROLE_OWNER
from services import db_backend
from ui.components import report_error, set_feedback

CACHE_TTL_SECONDS = 60


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner="Consultando el catálogo de validaciones...")
def _fetch_validations_cached() -> pd.DataFrame:
    return db_backend.fetch_validations()


def invalidate_cache() -> None:
    """Fuerza la recarga del catálogo tras cualquier modificación."""
    _fetch_validations_cached.clear()


def get_validations_data() -> Optional[pd.DataFrame]:
    """DataFrame del catálogo, o None si Lakebase no está disponible o falló la consulta."""
    if not db_backend.available:
        return None
    try:
        return _fetch_validations_cached()
    except Exception as exc:
        report_error("No se ha podido consultar el catálogo de validaciones.", exc)
        return None


def _is_approved(status: pd.Series) -> pd.Series:
    return status.fillna("").astype(str).str.strip().str.lower() == STATUS_APPROVED.lower()


def count_by_status(df: pd.DataFrame):
    if df is None or df.empty or "status" not in df.columns:
        return 0, 0
    approved = int(_is_approved(df["status"]).sum())
    return approved, len(df) - approved


def selection_mask(df: pd.DataFrame, mode: str) -> pd.Series:
    if mode == "drafts":
        return ~_is_approved(df["status"])
    return pd.Series(mode == "all", index=df.index)


def process_quick_select(mode: str, df_show: Optional[pd.DataFrame] = None) -> None:
    if mode == "drafts" and df_show is not None:
        draft_count = int((~_is_approved(df_show["status"])).sum())
        if draft_count == 0:
            set_feedback("info", "Todas las validaciones están aprobadas. No hay borradores pendientes.")
            mode = "none"
        else:
            set_feedback("success", f"Marcadas {draft_count} validación(es) en borrador.")
    elif mode == "all":
        set_feedback("success", "Marcadas todas las validaciones de la tabla.")
    else:
        mode = "none"
        set_feedback("info", "Se han desmarcado todas las validaciones.")
    st.session_state.select_mode = mode
    st.session_state.editor_version += 1
    st.rerun()


def _require_owner() -> bool:
    if st.session_state.get("user_role") != ROLE_OWNER:
        st.error("Acción reservada al perfil Owner.")
        return False
    return True


def _after_mutation(message: str) -> None:
    invalidate_cache()
    set_feedback("success", message)
    st.session_state.select_mode = "none"
    st.session_state.editor_version += 1
    st.rerun()


def process_approve(df_selected: pd.DataFrame) -> None:
    if not _require_owner():
        return
    if df_selected.empty:
        st.warning("Seleccione al menos una validación.")
        return
    pending = df_selected.loc[~_is_approved(df_selected["status"]), "validation_id"].tolist()
    if not pending:
        st.info("Todas las validaciones seleccionadas ya están aprobadas.")
        return
    try:
        affected = db_backend.update_status(pending, STATUS_APPROVED)
    except Exception as exc:
        report_error("No se ha podido aprobar la selección.", exc)
        return
    _after_mutation(f"Se han aprobado {affected} validación(es).")


def process_delete(df_selected: pd.DataFrame) -> None:
    if not _require_owner():
        return
    if df_selected.empty:
        st.warning("Seleccione al menos una validación.")
        return
    if _is_approved(df_selected["status"]).any():
        st.error("Acción bloqueada: no se pueden eliminar validaciones aprobadas. Desmárquelas antes de continuar.")
        return
    ids: List[str] = df_selected["validation_id"].tolist()
    try:
        affected = db_backend.delete_drafts(ids)
    except Exception as exc:
        report_error("No se ha podido eliminar la selección.", exc)
        return
    _after_mutation(f"Se han eliminado {affected} propuesta(s).")


def refresh_catalog() -> None:
    """Acción del botón 'Actualizar catálogo' (actualmente oculto)."""
    invalidate_cache()
    st.session_state.editor_version += 1
    st.session_state.select_mode = "none"
    st.rerun()
