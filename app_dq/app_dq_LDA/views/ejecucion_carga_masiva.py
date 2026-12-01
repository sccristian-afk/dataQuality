"""
VISTA: EJECUCIÓN DE CARGA MASIVA
================================
Accesible solo tras superar la comprobación de la plantilla. Muestra el
resumen del lote, la sentencia SQL resultante y ejecuta la inserción única
(esta última requiere conexión a Lakebase).
"""
import streamlit as st

from core.catalog_metadata import STATUS_DRAFT
from services import DuplicateValidationError, db_backend
from ui.components import page_header, report_error
from ui_logic import catalogo_reglas
from ui_logic.session import VIEW_ALTA, VIEW_CATALOGO


def _go(view: str, *pop_keys: str) -> None:
    for key in pop_keys:
        st.session_state.pop(key, None)
    st.session_state.active_view = view
    st.rerun()


def render() -> None:
    page_header("Ejecución de carga masiva", "Inserción del lote validado en una única sentencia SQL")

    done = st.session_state.get("bulk_execution_done")
    if done:
        st.success(
            f"Carga masiva completada: {done['count']} validación(es) registradas en estado "
            f"{STATUS_DRAFT} desde {done['file_name']}."
        )
        c1, c2, _ = st.columns([1.6, 1.6, 3])
        if c1.button("Ir al catálogo de reglas", type="primary", use_container_width=True):
            _go(VIEW_CATALOGO, "bulk_execution_done")
        if c2.button("Realizar otra carga", use_container_width=True):
            _go(VIEW_ALTA, "bulk_execution_done")
        return

    batch = st.session_state.get("bulk_validated_batch")
    if not batch or not batch.get("payloads"):
        st.warning("No hay ningún lote validado pendiente. Importe y compruebe primero una plantilla oficial.")
        if st.button("Volver a alta de validaciones", type="primary"):
            _go(VIEW_ALTA)
        return

    payloads, file_name = batch["payloads"], batch["file_name"]

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Validaciones a insertar", len(payloads))
    k2.metric("Tablas afectadas", len({p.table_id for p in payloads}))
    k3.metric("Severidad CRITICAL", sum(p.severity == "CRITICAL" for p in payloads))
    k4.metric("Estado inicial", STATUS_DRAFT)

    st.info(f"Archivo verificado: {file_name}. Todas las filas han superado la comprobación.")
    if batch.get("warning"):
        st.caption(batch["warning"])

    st.markdown("#### Resumen de validaciones")
    st.dataframe(batch["df_diag"], hide_index=True, use_container_width=True)

    with st.expander("Previsualizar sentencia SQL"):
        st.code(db_backend.build_bulk_insert_sql(payloads), language="sql")

    st.divider()

    col_exec, col_back, _ = st.columns([2, 1.5, 2.5])
    with col_exec:
        if st.button("Ejecutar carga masiva", type="primary", use_container_width=True,
                     key="btn_execute_single_sql_bulk", disabled=not db_backend.available):
            try:
                with st.spinner("Insertando validaciones en el catálogo..."):
                    db_backend.insert_validations(payloads)
            except DuplicateValidationError as dup:
                st.error("Algunos identificadores ya existen en el catálogo: " + ", ".join(sorted(dup.ids)))
            except Exception as exc:
                report_error("No se ha podido completar la carga masiva.", exc)
            else:
                catalogo_reglas.invalidate_cache()
                st.session_state["bulk_execution_done"] = {"count": len(payloads), "file_name": file_name}
                _go(st.session_state.active_view, "bulk_validated_batch")
    with col_back:
        if st.button("Cancelar y volver", use_container_width=True, key="btn_cancel_bulk_exec"):
            _go(VIEW_ALTA, "bulk_validated_batch")
