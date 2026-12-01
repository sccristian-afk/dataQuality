"""
SUBVISTA: ALTA INDIVIDUAL DE VALIDACIONES
=========================================
Formulario guiado. Las etiquetas proceden de la parametrización
(``parametrizar_tabla.xlsx``) y los campos de parámetros se adaptan a la regla.
"""
import streamlit as st

from core.catalog_metadata import (
    DEFAULT_OWNER, DEFAULT_TAGS, MAESTRO_REGLAS, MAESTRO_TABLAS, P_ALLOWED,
    P_COLUMNS, P_EXPRESSION, P_MERGE, P_QUERY, P_VALUE, SEVERITIES, STATUS_DRAFT,
)
from core.column_mapping import cfg
from core.models import ValidationInput
from core.validation import value_label
from services import db_backend
from ui.components import set_feedback, show_feedback
from ui_logic import alta_individual as logic

_AUTO_HELP = "Se completa automáticamente."


def _req(key: str) -> str:
    """Etiqueta de campo obligatorio."""
    return f"{cfg.get_col(key)} *"


def _text(key: str, widget_key: str, *, required: bool = True, label: str = "", **kwargs) -> str:
    text = st.text_input(
        label or (_req(key) if required else cfg.get_col(key)),
        key=widget_key, help=cfg.help(key), **kwargs,
    )
    return (text or "").strip()


def render() -> None:
    v = st.session_state.setdefault("alta_form_version", 0)
    k = lambda name: f"{name}_{v}"  # noqa: E731 - claves reiniciables tras guardar

    with st.container(border=True):
        st.markdown("#### Formulario de alta individual")
        show_feedback("alta_feedback")
        st.markdown(
            '<div class="req-box">Los campos marcados con <span class="req-mark">*</span> '
            "son obligatorios.</div>",
            unsafe_allow_html=True,
        )

        # 1. Identificación y tabla ------------------------------------------------
        st.markdown("##### 1. Identificación y tabla de destino")
        c1, c2, c3 = st.columns(3)
        with c1:
            id_val = _text("COL_ID_VALIDACION", k("v_id"), placeholder="Ej: val-038", max_chars=64)
        with c2:
            table_name = st.selectbox(
                _req("COL_NOMBRE_TABLA"), options=list(MAESTRO_TABLAS),
                key=k("v_tabla"), help=cfg.help("COL_NOMBRE_TABLA"),
            )
        table = MAESTRO_TABLAS[table_name]
        with c3:
            st.text_input(cfg.get_col("COL_DOMINIO_TABLA"), value=table.domain,
                          disabled=True, help=_AUTO_HELP, key=k("v_dominio_ro"))

        # 2. Regla ---------------------------------------------------------------
        st.markdown("##### 2. Regla de calidad")
        r1, r2, r3 = st.columns(3)
        with r1:
            rule_name = st.selectbox(
                _req("COL_NOMBRE_REGLA"), options=list(MAESTRO_REGLAS),
                key=k("v_regla"), help=cfg.help("COL_NOMBRE_REGLA"),
            )
        rule = MAESTRO_REGLAS[rule_name]
        with r2:
            st.text_input(cfg.get_col("COL_NOMBRE_TECNICO"), value=rule.technical_name,
                          disabled=True, help=_AUTO_HELP, key=k("v_tecnico_ro"))
        with r3:
            st.text_input(cfg.get_col("COL_DIMENSION_REGLA"), value=rule.dimension,
                          disabled=True, help=_AUTO_HELP, key=k("v_dimension_ro"))
        if rule.description:
            st.caption(rule.description)

        # 3. Parámetros ------------------------------------------------------------
        st.markdown("##### 3. Parámetros de la regla")
        cols = val = allowed = expr = query = merge = ""
        rk = f"{rule.rule_id}_{v}"  # claves por regla: evita arrastrar valores entre reglas

        if rule.requires(P_EXPRESSION):
            expr = st.text_area(_req("COL_PARAM_EXPRESION"), placeholder="Ej: importe > 0 AND estado = 'ACTIVO'",
                                key=f"vp_expr_{rk}", help=cfg.help("COL_PARAM_EXPRESION")).strip()
        elif rule.requires(P_QUERY):
            query = st.text_area(_req("COL_PARAM_QUERY_SQL"), placeholder="SELECT ... FROM ...",
                                 key=f"vp_query_{rk}", help=cfg.help("COL_PARAM_QUERY_SQL")).strip()
            merge = _text("COL_PARAM_MERGE_COLUMNAS", f"vp_merge_{rk}", placeholder="Ej: id_registro")
        elif rule.requires(P_COLUMNS):
            extras = [p for p in (P_VALUE, P_ALLOWED, P_MERGE) if rule.requires(p)]
            columns = st.columns(1 + len(extras))
            is_compare = rule.requires(P_MERGE)
            with columns[0]:
                cols = _text(
                    "COL_PARAM_COLUMNAS", f"vp_cols_{rk}",
                    label=f"{cfg.get_col('COL_PARAM_COLUMNAS')}{' de origen' if is_compare else ''} *",
                    placeholder="Ej: id_registro (separe varias con comas)",
                )
            for slot, param in zip(columns[1:], extras):
                with slot:
                    if param == P_VALUE:
                        val = _text("COL_PARAM_VALOR", f"vp_val_{rk}", label=f"{value_label(rule)} *",
                                    placeholder=rule.value_placeholder)
                    elif param == P_ALLOWED:
                        allowed = _text("COL_PARAM_CONJUNTO", f"vp_allowed_{rk}", placeholder="Ej: EUR, USD")
                    elif param == P_MERGE:
                        merge = _text("COL_PARAM_MERGE_COLUMNAS", f"vp_merge_{rk}",
                                      label=f"{cfg.get_col('COL_PARAM_MERGE_COLUMNAS')} de destino *",
                                      placeholder="Ej: id_registro")

        perimeter = _text(
            "COL_DEFINICION_PERIMETRO", k("vp_perimetro"), required=False,
            label=f"{cfg.get_col('COL_DEFINICION_PERIMETRO')} (opcional)",
            placeholder="Ej: STATUS = 'ACTIVO'",
        )

        # 4. Gobierno ------------------------------------------------------------
        st.markdown("##### 4. Gobierno y operación")
        g1, g2, g3, g4 = st.columns(4)
        with g1:
            severity = st.selectbox(_req("COL_SEVERIDAD"), options=list(SEVERITIES),
                                    key=k("v_sev"), help=cfg.help("COL_SEVERIDAD"))
        with g2:
            owner = _text("COL_OWNER", k("v_owner"), value=DEFAULT_OWNER, max_chars=255)
        with g3:
            tags = _text("COL_ETIQUETAS", k("v_tags"), required=False, value=DEFAULT_TAGS, max_chars=255)
        with g4:
            st.text_input(cfg.get_col("COL_ESTADO"), value=STATUS_DRAFT, disabled=True,
                          help="Las nuevas validaciones se registran como borrador hasta su aprobación.",
                          key=k("v_estado_ro"))
        is_active = st.checkbox(cfg.get_col("COL_VALIDACION_ACTIVA"), value=True,
                                key=k("v_activa"), help=cfg.help("COL_VALIDACION_ACTIVA"))

        button_label = "Guardar validación" if db_backend.available else "Comprobar validación"
        if st.button(button_label, type="primary", key=k("btn_guardar")):
            data = ValidationInput(
                id_validacion=id_val, table_name=table_name, rule_name=rule_name,
                columns=cols, value=val, allowed_values=allowed, expression=expr,
                query=query, merge_columns=merge, perimeter=perimeter,
                severity=severity, owner=owner, tags=tags, is_active=is_active,
            )
            if logic.validate_and_save(data):
                set_feedback("success", f"Validación '{id_val}' registrada en estado {STATUS_DRAFT}.",
                             key="alta_feedback")
                st.session_state.alta_form_version = v + 1
                st.rerun()
