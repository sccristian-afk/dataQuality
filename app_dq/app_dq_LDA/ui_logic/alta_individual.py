"""
CONTROLADOR: ALTA INDIVIDUAL DE VALIDACIONES
============================================
Valida el formulario con las reglas de negocio compartidas y, si Lakebase
está disponible, persiste la propuesta en estado Draft.
"""
import streamlit as st

from core.models import ValidationInput
from core.validation import validate_and_build
from services import LakebaseUnavailableError, DuplicateValidationError, db_backend
from ui.components import report_error
from ui_logic import catalogo_reglas


def validate_and_save(data: ValidationInput) -> bool:
    """Devuelve True si la validación se guardó correctamente."""
    errors, payload = validate_and_build(data, st.session_state.user_email)

    if errors:
        st.error("No se ha podido guardar la validación. Revise los siguientes campos:")
        st.markdown("\n".join(f"- {e}" for e in errors))
        return False

    if not db_backend.available:
        st.success("Los datos de la validación son correctos.")
        return False

    try:
        with st.spinner("Guardando validación en el catálogo..."):
            db_backend.insert_validations([payload])
        catalogo_reglas.invalidate_cache()
        return True
    except DuplicateValidationError:
        st.error(f"Ya existe una validación con el identificador '{payload.id_validacion}'.")
    except LakebaseUnavailableError:
        st.error("No es posible guardar la validación en este momento.")
    except Exception as exc:
        report_error("No se ha podido guardar la validación en el catálogo.", exc)
    return False
