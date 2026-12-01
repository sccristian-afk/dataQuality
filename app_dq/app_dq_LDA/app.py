"""
ORQUESTADOR DE LA APLICACIÓN
============================
Configura la página, aplica la identidad corporativa y gestiona login,
barra lateral y despacho de vistas según el perfil del usuario.
"""
import logging

import streamlit as st

from core.settings import settings
from ui.components import profile_card, show_feedback
from ui.styles import inject_styles
from ui_logic import session as ui_session
from views import REGISTERED_VIEWS

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)

st.set_page_config(
    page_title="Línea Directa · Gobierno de Calidad de Datos",
    page_icon="☎️",
    layout="wide",
)
inject_styles()
ui_session.init_session_state()
ui_session.enforce_session_timeout()


def render_login() -> None:
    st.markdown(
        """<div class="ld-header">
               <div class="ld-title">LÍNEA DIRECTA ASEGURADORA</div>
               <div class="ld-subtitle">Plataforma de Gobierno y Calidad de Datos</div>
           </div>""",
        unsafe_allow_html=True,
    )
    _, center, _ = st.columns([1, 1.6, 1])
    with center, st.container(border=True):
        st.markdown("### Iniciar sesión")
        show_feedback()
        with st.form("form_login", clear_on_submit=False):
            email = st.text_input("Correo electrónico", placeholder="usuario@lineadirecta.es",
                                  autocomplete="username")
            password = st.text_input("Contraseña", type="password", autocomplete="current-password")
            if st.form_submit_button("Acceder", type="primary", use_container_width=True):
                ui_session.process_login(email, password)
        st.markdown('<div class="ld-login-foot">Acceso restringido a personal autorizado.</div>',
                    unsafe_allow_html=True)


def render_sidebar(role: str) -> None:
    with st.sidebar:
        st.markdown(
            '<p class="ld-brand">LÍNEA DIRECTA</p>'
            '<div class="ld-brand-sub">Data Quality Governance Platform</div>',
            unsafe_allow_html=True,
        )
        profile_card(role)
        st.divider()

        for view_name, view in REGISTERED_VIEWS.items():
            if not view.show_in_sidebar or not view.is_allowed(role):
                continue
            is_active = st.session_state.active_view == view_name
            if st.button(view.title, type="primary" if is_active else "secondary",
                         use_container_width=True, key=f"nav_{view_name}"):
                st.session_state.active_view = view_name
                st.session_state.feedback_msg = None
                st.rerun()

        st.divider()
        if st.button("Cerrar sesión", use_container_width=True, key="btn_logout"):
            ui_session.process_logout()


def render_active_view(role: str) -> None:
    view = REGISTERED_VIEWS.get(st.session_state.active_view)
    if view is None:
        st.session_state.active_view = ui_session.get_default_view_for_role(role)
        st.rerun()
    if not view.is_allowed(role):
        st.error("Su perfil no tiene permisos para acceder a esta pantalla.")
        return
    view.render_func()


if not st.session_state.authenticated:
    render_login()
    st.stop()

current_role = st.session_state.user_role
render_sidebar(current_role)
render_active_view(current_role)
