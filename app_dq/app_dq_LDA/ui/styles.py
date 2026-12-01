"""
ESTILOS CORPORATIVOS
====================
Hoja de estilos única de la aplicación (Línea Directa).
"""
import streamlit as st

_CSS = """
<style>
:root {
    --ld-red: #D3131A; --ld-dark-red: #A50E14; --ld-dark: #212529;
    --ld-muted: #6C757D; --ld-gray-bg: #F8F9FA; --ld-border: #DEE2E6;
}

/* ---------- Barra lateral: marca ---------- */
.ld-brand { font-size: 1.15rem; font-weight: 800; letter-spacing: 0.6px; color: var(--ld-dark); margin: 0; }
.ld-brand-sub { font-size: 0.80rem; color: var(--ld-muted); margin-top: 2px; }

/* ---------- Barra lateral: perfil ---------- */
.ld-profile { display: flex; align-items: center; gap: 10px; padding: 10px 12px; margin: 14px 0 4px 0;
    border: 1px solid var(--ld-border); border-radius: 8px; background: #FFFFFF; }
.ld-profile-avatar { width: 34px; height: 34px; border-radius: 50%; display: flex; align-items: center;
    justify-content: center; font-weight: 700; font-size: 0.85rem; color: #FFFFFF; background: var(--ld-red); flex-shrink: 0; }
.ld-profile-avatar.role-user  { background: #495057; }
.ld-profile-avatar.role-owner { background: var(--ld-red); }
.ld-profile-avatar.role-admin { background: var(--ld-dark); }
.ld-profile-role { font-weight: 700; font-size: 0.95rem; color: var(--ld-dark); line-height: 1.1; }
.ld-profile-desc { font-size: 0.76rem; color: var(--ld-muted); line-height: 1.2; margin-top: 2px; }

/* ---------- Barra lateral: navegación ---------- */
section[data-testid="stSidebar"] div.stButton > button {
    background: transparent !important; border: none !important; border-radius: 0 !important;
    box-shadow: none !important; padding: 6px 12px !important; margin: 2px 0 !important;
    text-align: left !important; justify-content: flex-start !important; display: flex !important;
    width: 100% !important; transition: color 0.15s ease, border-left 0.15s ease;
}
section[data-testid="stSidebar"] div.stButton > button[kind="primary"] {
    color: var(--ld-red) !important; font-weight: 700 !important; font-size: 1.05rem !important;
    border-left: 3px solid var(--ld-red) !important;
}
section[data-testid="stSidebar"] div.stButton > button[kind="secondary"] {
    color: #495057 !important; font-weight: 500 !important; font-size: 1.02rem !important;
    border-left: 3px solid transparent !important;
}
section[data-testid="stSidebar"] div.stButton > button:hover {
    background-color: rgba(211, 19, 26, 0.04) !important; color: var(--ld-red) !important;
}
section[data-testid="stSidebar"] div.st-key-btn_logout > button,
section[data-testid="stSidebar"] div.st-key-btn_logout div.stButton > button {
    color: var(--ld-muted) !important; font-size: 0.90rem !important; font-weight: 500 !important;
}

/* ---------- Botones principales ---------- */
div[data-testid="stMain"] div.stButton > button[kind="primary"],
div[data-testid="stFormSubmitButton"] > button,
div[data-testid="stDownloadButton"] > button[kind="primary"] {
    background-color: var(--ld-red) !important; color: #FFFFFF !important; border: none !important;
    font-weight: 600 !important; border-radius: 4px !important;
}
div[data-testid="stMain"] div.stButton > button[kind="primary"]:hover,
div[data-testid="stFormSubmitButton"] > button:hover,
div[data-testid="stDownloadButton"] > button[kind="primary"]:hover {
    background-color: var(--ld-dark-red) !important; color: #FFFFFF !important;
}
div[data-testid="stMain"] div.stButton > button:disabled { opacity: 0.55 !important; }

/* ---------- Catálogo: selección rápida y acciones ---------- */
div.st-key-btn_sel_drafts button, div.st-key-btn_sel_all button, div.st-key-btn_desel_all button {
    background-color: var(--ld-gray-bg) !important; color: #495057 !important; border: 1px solid #CED4DA !important;
    border-radius: 20px !important; font-size: 0.88rem !important; font-weight: 500 !important; padding: 4px 14px !important;
}
div.st-key-btn_sel_drafts button:hover, div.st-key-btn_sel_all button:hover, div.st-key-btn_desel_all button:hover {
    background-color: #E9ECEF !important; border-color: #ADB5BD !important; color: var(--ld-dark) !important;
}
div.st-key-btn_aprobar_action button {
    background-color: var(--ld-red) !important; color: #FFFFFF !important; border: none !important;
    font-weight: 700 !important; border-radius: 6px !important; padding: 8px 18px !important;
}
div.st-key-btn_aprobar_action button:hover { background-color: var(--ld-dark-red) !important; }
div.st-key-btn_eliminar_action button {
    background-color: #FFF5F5 !important; color: var(--ld-red) !important; border: 1.5px solid var(--ld-red) !important;
    font-weight: 700 !important; border-radius: 6px !important; padding: 8px 18px !important;
}
div.st-key-btn_eliminar_action button:hover { background-color: var(--ld-red) !important; color: #FFFFFF !important; }

/* ---------- Pestañas ---------- */
div[data-testid="stTabs"] button[role="tab"] { font-size: 0.98rem; font-weight: 600; color: #495057; padding: 10px 20px; }
div[data-testid="stTabs"] button[role="tab"][aria-selected="true"] { color: var(--ld-red) !important; border-bottom-color: var(--ld-red) !important; }

/* ---------- Cabeceras y avisos ---------- */
.ld-header { border-left: 6px solid var(--ld-red); padding-left: 16px; margin-bottom: 24px; }
.ld-title { color: var(--ld-dark); font-size: 1.85rem; font-weight: 700; margin-bottom: 2px; }
.ld-subtitle { color: var(--ld-muted); font-size: 0.95rem; margin-top: 0; }
.req-mark { color: var(--ld-red); font-weight: 800; }
.req-box { background-color: #FFF5F5; border-left: 4px solid var(--ld-red); padding: 12px 16px; margin-bottom: 20px;
    border-radius: 3px; font-size: 0.92rem; color: #333333; }
    border-left: 4px solid #6C757D; border-radius: 4px; padding: 12px 16px; margin: 4px 0 18px 0; }
.step-badge { display: inline-block; background-color: #FFF5F5; color: var(--ld-red); border: 1px solid #F5C2C7;
    font-weight: 700; font-size: 0.78rem; padding: 2px 10px; border-radius: 12px; margin-bottom: 8px;
    letter-spacing: 0.3px; text-transform: uppercase; }
.ld-login-foot { text-align: center; color: var(--ld-muted); font-size: 0.80rem; margin-top: 8px; }
</style>
"""


def inject_styles() -> None:
    st.markdown(_CSS, unsafe_allow_html=True)
