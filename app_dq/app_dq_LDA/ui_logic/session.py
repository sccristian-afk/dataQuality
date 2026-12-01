"""
CONTROLADOR DE SESIÓN Y AUTENTICACIÓN
=====================================
Estado de sesión, login (con bloqueo temporal por intentos fallidos),
caducidad por inactividad y logout.
"""
import logging
import time

import streamlit as st

from core.auth import authenticate
from core.roles import ROLE_ADMIN, ROLE_OWNER
from core.settings import settings

logger = logging.getLogger("app_dq")

VIEW_ALTA = "Alta de validaciones"
VIEW_EJECUCION = "Ejecución carga masiva"
VIEW_CATALOGO = "Catálogo de reglas"
VIEW_PROFILING = "Profiling"
VIEW_CONFIGURACION = "Configuración"

_SESSION_DEFAULTS = {
    "authenticated": False,
    "user_email": "",
    "user_role": "",
    "user_name": "",
    "active_view": VIEW_ALTA,
    "editor_version": 0,
    "select_mode": "none",
    "feedback_msg": None,
    "login_failures": 0,
    "login_locked_until": 0.0,
    "last_activity": 0.0,
}

# Claves de trabajo que se eliminan al cerrar sesión
_TRANSIENT_KEYS = (
    "bulk_validated_batch", "bulk_validation_report", "bulk_execution_done",
    "confirm_tpl_dl", "config_feedback",
)


def get_default_view_for_role(role: str) -> str:
    if role == ROLE_ADMIN:
        return VIEW_CONFIGURACION
    if role == ROLE_OWNER:
        return VIEW_CATALOGO
    return VIEW_ALTA


def init_session_state() -> None:
    for key, value in _SESSION_DEFAULTS.items():
        st.session_state.setdefault(key, value)


def enforce_session_timeout() -> bool:
    """Cierra la sesión si se superó el tiempo de inactividad. Devuelve True si caducó."""
    if not st.session_state.authenticated:
        return False
    now = time.time()
    last = st.session_state.last_activity or now
    if now - last > settings.session_timeout_minutes * 60:
        logger.info("Sesión caducada por inactividad: %s", st.session_state.user_email)
        _reset_session()
        st.session_state.feedback_msg = ("info", "Tu sesión ha caducado por inactividad. Vuelve a iniciar sesión.")
        return True
    st.session_state.last_activity = now
    return False


def process_login(email: str, password: str) -> None:
    now = time.time()
    locked_until = st.session_state.login_locked_until
    if now < locked_until:
        st.error(f"Demasiados intentos fallidos. Inténtalo de nuevo en {int(locked_until - now) + 1} segundos.")
        return

    if not (email or "").strip() or not (password or "").strip():
        st.error("Introduce el correo electrónico y la contraseña.")
        return

    user = authenticate(email, password)
    if user is None:
        st.session_state.login_failures += 1
        logger.warning("Intento de acceso fallido para '%s'.", (email or "").strip().lower())
        if st.session_state.login_failures >= settings.max_login_attempts:
            st.session_state.login_failures = 0
            st.session_state.login_locked_until = now + settings.login_lockout_seconds
            st.error(
                f"Demasiados intentos fallidos. El acceso queda bloqueado durante "
                f"{settings.login_lockout_seconds} segundos."
            )
        else:
            st.error("Credenciales incorrectas.")
        return

    logger.info("Acceso correcto: %s (%s)", user.email, user.role)
    st.session_state.update(
        authenticated=True,
        user_email=user.email,
        user_role=user.role,
        user_name=user.full_name,
        active_view=get_default_view_for_role(user.role),
        login_failures=0,
        login_locked_until=0.0,
        last_activity=now,
    )
    st.rerun()


def _reset_session() -> None:
    for key in _TRANSIENT_KEYS:
        st.session_state.pop(key, None)
    st.session_state.update({
        k: v for k, v in _SESSION_DEFAULTS.items()
        if k not in ("login_failures", "login_locked_until")
    })


def process_logout() -> None:
    logger.info("Cierre de sesión: %s", st.session_state.user_email)
    _reset_session()
    st.rerun()
