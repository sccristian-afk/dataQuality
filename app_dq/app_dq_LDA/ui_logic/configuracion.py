"""
CONTROLADOR: CONFIGURACIÓN (ADMIN)
==================================
Lectura del fichero de mapeo de etiquetas y alta de nuevas filas, sin permitir
modificar ni eliminar las existentes. No requiere conexión a Lakebase.

Nota: en Databricks Apps el sistema de ficheros de la aplicación no es
persistente entre despliegues/reinicios. Los cambios realizados desde esta
pantalla deben incorporarse también al fichero del repositorio.
"""
import logging
import os
import re
import tempfile
import threading

import pandas as pd
import streamlit as st

from core.column_mapping import COLUMNS, DEFAULT_LABELS, SHEET_NAME, cfg
from core.roles import ROLE_ADMIN
from ui.components import report_error, set_feedback

logger = logging.getLogger("app_dq")

VAR_RE = re.compile(r"^COL_[A-Z0-9_]{1,60}$")
_write_lock = threading.Lock()


def load_config_data() -> pd.DataFrame:
    path = cfg.path
    if path.exists():
        try:
            df = pd.read_excel(path, sheet_name=SHEET_NAME, dtype=str).fillna("")
            for col in COLUMNS:
                if col not in df.columns:
                    df[col] = ""
            return df[COLUMNS]
        except Exception as exc:
            report_error("No se ha podido leer el fichero de parametrización.", exc)
            return pd.DataFrame(columns=COLUMNS)
    return pd.DataFrame([(k, v, "") for k, v in DEFAULT_LABELS.items()], columns=COLUMNS)


def append_config_row(variable_interna: str, nombre_columna: str, descripcion: str) -> bool:
    if st.session_state.get("user_role") != ROLE_ADMIN:
        st.error("Acción reservada al perfil Admin.")
        return False

    var = (variable_interna or "").strip().upper()
    nombre = (nombre_columna or "").strip()
    desc = (descripcion or "").strip()

    if not var or not nombre:
        st.error("La variable interna y la etiqueta funcional son obligatorias.")
        return False
    if not VAR_RE.match(var):
        st.error("La variable interna debe tener el formato COL_NOMBRE (mayúsculas, números y '_').")
        return False
    if len(nombre) > 100 or len(desc) > 500:
        st.error("La etiqueta (máx. 100) o la descripción (máx. 500) superan la longitud permitida.")
        return False

    with _write_lock:
        df_current = load_config_data()
        existing = set(df_current["Variable_Interna"].astype(str).str.strip().str.upper())
        if var in existing:
            st.error(f"La variable '{var}' ya existe. No se permite modificar ni duplicar registros.")
            return False

        df_updated = pd.concat(
            [df_current, pd.DataFrame([{"Variable_Interna": var, "Nombre_Columna_Excel": nombre,
                                        "Descripcion": desc}])],
            ignore_index=True,
        )
        try:
            # Escritura atómica: fichero temporal + reemplazo
            fd, tmp_path = tempfile.mkstemp(suffix=".xlsx", dir=str(cfg.path.parent))
            os.close(fd)
            try:
                df_updated.to_excel(tmp_path, sheet_name=SHEET_NAME, index=False)
                os.replace(tmp_path, cfg.path)
            finally:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
        except Exception as exc:
            report_error("No se ha podido guardar la nueva fila.", exc)
            return False

    cfg.reload()
    logger.info("Parametrización: nueva variable %s añadida por %s", var, st.session_state.get("user_email"))
    set_feedback("success", f"Variable '{var}' añadida correctamente.", key="config_feedback")
    st.session_state["config_form_version"] = st.session_state.get("config_form_version", 0) + 1
    st.rerun()
    return True
