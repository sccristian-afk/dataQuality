"""
VISTA: CONFIGURACIÓN (ADMIN)
============================
Consulta de la parametrización de etiquetas (solo lectura) y alta de nuevas
filas. Funciona sin conexión a Lakebase.
"""
import streamlit as st

from core.roles import ROLE_ADMIN
from ui.components import page_header, show_feedback
from ui_logic import configuracion as logic


def render() -> None:
    if st.session_state.get("user_role") != ROLE_ADMIN:
        st.error("Acceso restringido al perfil Admin.")
        return

    page_header("Configuración del sistema", "Parametrización de etiquetas funcionales de la plataforma")
    show_feedback("config_feedback")

    v = st.session_state.get("config_form_version", 0)
    with st.container(border=True):
        st.markdown("#### Añadir nuevo parámetro")
        st.caption("Los registros existentes están protegidos contra edición. Solo se permite añadir nuevas filas.")
        with st.form(f"form_add_config_row_{v}"):
            c1, c2 = st.columns(2)
            var = c1.text_input("Variable interna *", placeholder="Ej: COL_NUEVO_PARAMETRO", key=f"cfg_var_{v}")
            name = c2.text_input("Etiqueta funcional *", placeholder="Ej: Nuevo parámetro", key=f"cfg_nom_{v}")
            desc = st.text_input("Descripción", placeholder="Descripción funcional (opcional)", key=f"cfg_desc_{v}")
            if st.form_submit_button("Añadir parámetro", type="primary"):
                logic.append_config_row(var, name, desc)

    st.divider()
    df = logic.load_config_data()
    st.markdown(f"#### Parámetros registrados ({len(df)})")
    st.dataframe(
        df, use_container_width=True, hide_index=True,
        column_config={
            "Variable_Interna": st.column_config.TextColumn("Variable interna"),
            "Nombre_Columna_Excel": st.column_config.TextColumn("Etiqueta funcional"),
            "Descripcion": st.column_config.TextColumn("Descripción"),
        },
    )
