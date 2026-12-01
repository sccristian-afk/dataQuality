"""
SUBVISTA: CARGA MASIVA DE VALIDACIONES
======================================
Paso 1: descarga de la plantilla oficial.
Paso 2: importación y comprobación; si todo es correcto se pasa a la pantalla
        de ejecución. Ambos pasos funcionan sin conexión a Lakebase.
"""
import streamlit as st

from core.settings import settings
from ui_logic import carga_masiva as logic
from ui_logic.session import VIEW_EJECUCION

TEMPLATE_FILENAME = "plantilla_validaciones_DQ.xlsx"
# Altura común (px) de las tarjetas de los pasos 1 y 2 para que se vean simétricas
STEP_BOX_HEIGHT = 430
XLSX_MIME = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"


def _set_confirm_download(value: bool) -> None:
    st.session_state.confirm_tpl_dl = value


def _render_download_step() -> None:
    st.markdown('<span class="step-badge">Paso 1</span>', unsafe_allow_html=True)
    st.markdown("#### Descargar plantilla oficial")
    st.caption(
        "Libro Excel con los desplegables vigentes del catálogo y la guía de "
        "campos obligatorios por tipo de regla."
    )
    if not st.session_state.get("confirm_tpl_dl"):
        st.button("Descargar plantilla oficial", use_container_width=True, key="btn_request_template",
                  on_click=_set_confirm_download, args=(True,))
        return

    st.markdown(
        '<div class="req-box">Se generará una nueva plantilla firmada. No modifique ni elimine '
        "columnas ni pestañas del libro.</div>",
        unsafe_allow_html=True,
    )
    c_conf, c_canc = st.columns(2)
    with c_conf:
        st.download_button(
            "Confirmar descarga", data=logic.generate_template_bytes(), file_name=TEMPLATE_FILENAME,
            mime=XLSX_MIME, type="primary", use_container_width=True, key="btn_confirm_download_tpl",
            on_click=_set_confirm_download, args=(False,),
        )
    with c_canc:
        st.button("Cancelar", use_container_width=True, key="btn_cancel_download_tpl",
                  on_click=_set_confirm_download, args=(False,))


def _render_upload_step() -> None:
    st.markdown('<span class="step-badge">Paso 2</span>', unsafe_allow_html=True)
    st.markdown("#### Importar y comprobar plantilla")
    st.caption(
        f"Adjunte la plantilla oficial cumplimentada (máximo {settings.max_bulk_rows} filas). "
        "Se verificará su autenticidad y cada campo obligatorio."
    )
    uploaded = st.file_uploader("Seleccionar archivo Excel (.xlsx)", type=["xlsx"],
                                label_visibility="collapsed", key="bulk_excel_uploader")

    if not st.button("Analizar y comprobar plantilla", type="primary", use_container_width=True,
                     disabled=uploaded is None, key="btn_bulk_analyze"):
        return

    st.session_state.pop("bulk_validation_report", None)
    st.session_state.pop("bulk_upload_error", None)
    ok, message, df_parsed = logic.validate_template_authenticity(uploaded)
    if not ok or df_parsed is None:
        # Se muestra bajo las tarjetas para no alterar su tamaño
        st.session_state["bulk_upload_error"] = message
        return

    all_ok, df_diag, payloads, warning = logic.validate_bulk_business_rules(
        df_parsed, st.session_state.get("user_email", "unknown")
    )
    if not all_ok:
        st.session_state["bulk_validation_report"] = {"file_name": uploaded.name, "df_diag": df_diag}
        return

    st.session_state["bulk_validated_batch"] = {
        "file_name": uploaded.name,
        "df_diag": df_diag,
        "payloads": payloads,
        "warning": warning,
    }
    st.session_state.active_view = VIEW_EJECUCION
    st.rerun()


def render() -> None:
    col_step1, col_step2 = st.columns(2, gap="large")
    with col_step1, st.container(border=True, height=STEP_BOX_HEIGHT):
        _render_download_step()
    with col_step2, st.container(border=True, height=STEP_BOX_HEIGHT):
        _render_upload_step()

    upload_error = st.session_state.pop("bulk_upload_error", None)
    if upload_error:
        st.error(upload_error)

    report = st.session_state.get("bulk_validation_report")
    if report:
        df_diag = report["df_diag"]
        err_count = int((df_diag[logic.COL_STATUS] == logic.STATUS_KO).sum())
        st.divider()
        st.error(
            f"Comprobación no superada en {report['file_name']}: {err_count} fila(s) con errores. "
            "Corrija el Excel y vuelva a importarlo."
        )
        st.dataframe(df_diag, hide_index=True, use_container_width=True)
