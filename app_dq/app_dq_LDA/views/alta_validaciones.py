"""
VISTA: ALTA DE VALIDACIONES
===========================
Pantalla principal de alta con pestañas: alta individual y carga masiva.
"""
import streamlit as st

from ui.components import page_header
from views import alta_individual, carga_masiva


def render() -> None:
    page_header(
        "Alta de validaciones",
        "Registro de reglas de calidad de datos en el catálogo corporativo",
    )
    tab_individual, tab_masiva = st.tabs(["Alta individual", "Carga masiva"])
    with tab_individual:
        alta_individual.render()
    with tab_masiva:
        carga_masiva.render()
