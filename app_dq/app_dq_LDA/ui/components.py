"""
COMPONENTES DE INTERFAZ REUTILIZABLES
=====================================
"""
import html
import logging
import uuid

import streamlit as st

from core.roles import ROLE_DESCRIPTIONS

logger = logging.getLogger("app_dq")


def page_header(title: str, subtitle: str = "") -> None:
    st.markdown(
        f"""<div class="ld-header">
                <div class="ld-title">{html.escape(title)}</div>
                <div class="ld-subtitle">{html.escape(subtitle)}</div>
            </div>""",
        unsafe_allow_html=True,
    )


def profile_card(role: str) -> None:
    """Tarjeta discreta con el perfil del usuario para la barra lateral."""
    safe_role = html.escape(role or "")
    initial = safe_role[:1].upper() or "?"
    desc = html.escape(ROLE_DESCRIPTIONS.get(role, ""))
    st.markdown(
        f"""<div class="ld-profile">
                <div class="ld-profile-avatar role-{safe_role.lower()}">{initial}</div>
                <div>
                    <div class="ld-profile-role">{safe_role}</div>
                    <div class="ld-profile-desc">{desc}</div>
                </div>
            </div>""",
        unsafe_allow_html=True,
    )


def set_feedback(kind: str, message: str, key: str = "feedback_msg") -> None:
    """Guarda un mensaje para mostrarlo tras el siguiente rerun."""
    st.session_state[key] = (kind, message)


def show_feedback(key: str = "feedback_msg") -> None:
    feedback = st.session_state.pop(key, None)
    if feedback:
        kind, message = feedback
        {"success": st.success, "info": st.info, "warning": st.warning}.get(kind, st.error)(message)


def report_error(user_message: str, exc: Exception) -> None:
    """
    Registra el detalle técnico en los logs de la App y muestra al usuario un
    mensaje limpio con una referencia para soporte (sin exponer trazas internas).
    """
    ref = uuid.uuid4().hex[:8].upper()
    logger.error("[ref %s] %s", ref, user_message, exc_info=exc)
    st.error(f"{user_message} Si el problema persiste, contacte con soporte indicando la referencia {ref}.")
