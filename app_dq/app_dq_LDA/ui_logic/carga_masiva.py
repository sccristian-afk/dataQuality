"""
CONTROLADOR: CARGA MASIVA DE VALIDACIONES
=========================================
* Genera la plantilla oficial Excel con firma HMAC y huella del estado inicial.
* Verifica que el fichero importado sea exclusivamente esa plantilla, modificada.
* Aplica a cada fila las mismas reglas de negocio que el alta individual.

Ninguna de estas fases requiere conexión a Lakebase (salvo la comprobación de
identificadores ya existentes, que se omite si no hay conexión).
"""
import hashlib
import hmac
import io
import logging
import uuid
import zipfile
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import openpyxl
import pandas as pd
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter
from openpyxl.worksheet.datavalidation import DataValidation

from core.catalog_metadata import (
    DEFAULT_TAGS, MAESTRO_REGLAS, MAESTRO_TABLAS, P_ALLOWED, P_COLUMNS,
    P_EXPRESSION, P_MERGE, P_QUERY, P_VALUE, SEVERITIES,
)
from core.column_mapping import cfg
from core.models import ValidationInput, ValidationPayload
from core.settings import settings
from core.validation import validate_and_build
from services import db_backend

logger = logging.getLogger("app_dq")

TEMPLATE_SIGNATURE = "app_dq_linea_directa_v3"
TEMPLATE_CATEGORY = "DQ_OFFICIAL_TEMPLATE"
SHEET_DATA = "Carga_Masiva"
SHEET_GUIDE = "Guia_Reglas"
SHEET_META = "_sys_meta"
MAX_UNCOMPRESSED_BYTES = 50 * 1024 * 1024  # protección frente a "zip bombs"

COL_EXCEL_ROW = "Fila Excel"
COL_STATUS = "Resultado"
COL_DETAIL = "Detalle"
STATUS_OK = "Válida"
STATUS_KO = "Con errores"

# Orden de columnas de la plantilla (constantes lógicas)
TEMPLATE_KEYS = [
    "COL_ID_VALIDACION", "COL_NOMBRE_TABLA", "COL_NOMBRE_REGLA", "COL_PARAM_COLUMNAS",
    "COL_PARAM_VALOR", "COL_PARAM_CONJUNTO", "COL_PARAM_EXPRESION", "COL_PARAM_QUERY_SQL",
    "COL_PARAM_MERGE_COLUMNAS", "COL_DEFINICION_PERIMETRO", "COL_SEVERIDAD", "COL_OWNER",
    "COL_ETIQUETAS", "COL_VALIDACION_ACTIVA",
]

_PARAM_KEYS = {
    P_COLUMNS: "COL_PARAM_COLUMNAS",
    P_VALUE: "COL_PARAM_VALOR",
    P_ALLOWED: "COL_PARAM_CONJUNTO",
    P_EXPRESSION: "COL_PARAM_EXPRESION",
    P_QUERY: "COL_PARAM_QUERY_SQL",
    P_MERGE: "COL_PARAM_MERGE_COLUMNAS",
}
_PARAM_ORDER = (P_COLUMNS, P_VALUE, P_ALLOWED, P_EXPRESSION, P_QUERY, P_MERGE)


def get_template_columns() -> List[str]:
    return [cfg.get_col(k) for k in TEMPLATE_KEYS]


def _col_letter(key: str) -> str:
    return get_column_letter(TEMPLATE_KEYS.index(key) + 1)


def _compute_template_hmac(template_id: str, columns: List[str], initial_hash: str) -> str:
    payload = f"{TEMPLATE_SIGNATURE}::{template_id}::{'|'.join(columns)}::{initial_hash}".encode("utf-8")
    return hmac.new(settings.template_secret.encode("utf-8"), payload, hashlib.sha256).hexdigest()


def _hash_sheet_content(ws) -> str:
    rows_repr = []
    for row in ws.iter_rows(values_only=True):
        cleaned = tuple("" if v is None else str(v).strip() for v in row)
        if any(cleaned):
            rows_repr.append("|".join(cleaned))
    return hashlib.sha256("\n".join(rows_repr).encode("utf-8")).hexdigest()


# --------------------------------------------------------------------------- #
# Generación de plantilla
# --------------------------------------------------------------------------- #
def generate_template_bytes() -> bytes:
    cols = get_template_columns()
    template_id = str(uuid.uuid4())
    last_row = settings.max_bulk_rows + 1

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = SHEET_DATA
    ws.append(cols)

    header_fill = PatternFill(start_color="D3131A", end_color="D3131A", fill_type="solid")
    header_font = Font(color="FFFFFF", bold=True)
    for cell in ws[1]:
        cell.fill = header_fill
        cell.font = header_font
        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
        ws.column_dimensions[cell.column_letter].width = 24
    ws.freeze_panes = "A2"

    # Guía de parámetros obligatorios por regla (con las etiquetas vigentes)
    ws_guide = wb.create_sheet(title=SHEET_GUIDE)
    ws_guide.append([cfg.get_col("COL_NOMBRE_REGLA"), "Descripción", "Campos obligatorios", "Ejemplo"])
    for name, rule in MAESTRO_REGLAS.items():
        required = []
        for param in _PARAM_ORDER:
            if rule.requires(param):
                label = cfg.get_col(_PARAM_KEYS[param])
                if param == P_VALUE and rule.value_label:
                    label = f"{label} ({rule.value_label.lower()})"
                required.append(label)
        ws_guide.append([name, rule.description, ", ".join(required), rule.example])
    for cell in ws_guide[1]:
        cell.fill = PatternFill(start_color="495057", end_color="495057", fill_type="solid")
        cell.font = header_font
    for letter, width in zip("ABCD", (26, 55, 55, 45)):
        ws_guide.column_dimensions[letter].width = width

    # Hoja oculta con listas de los desplegables y firma
    ws_meta = wb.create_sheet(title=SHEET_META)
    lists = {
        "D": ("TABLAS", list(MAESTRO_TABLAS), "COL_NOMBRE_TABLA"),
        "E": ("REGLAS", list(MAESTRO_REGLAS), "COL_NOMBRE_REGLA"),
        "F": ("SEVERIDADES", list(SEVERITIES), "COL_SEVERIDAD"),
        "G": ("ACTIVOS", ["True", "False"], "COL_VALIDACION_ACTIVA"),
    }
    for meta_col, (title, values, target_key) in lists.items():
        ws_meta[f"{meta_col}1"] = title
        for idx, val in enumerate(values, start=2):
            ws_meta[f"{meta_col}{idx}"] = val
        dv = DataValidation(
            type="list",
            formula1=f"={SHEET_META}!${meta_col}$2:${meta_col}${len(values) + 1}",
            allow_blank=True,
        )
        ws.add_data_validation(dv)
        letter = _col_letter(target_key)
        dv.add(f"{letter}2:{letter}{last_row}")

    initial_hash = _hash_sheet_content(ws)
    ws_meta["A1"], ws_meta["B1"] = "SIGNATURE", TEMPLATE_SIGNATURE
    ws_meta["A2"], ws_meta["B2"] = "TEMPLATE_ID", template_id
    ws_meta["A3"], ws_meta["B3"] = "INITIAL_HASH", initial_hash
    ws_meta["A4"], ws_meta["B4"] = "SCHEMA_HMAC", _compute_template_hmac(template_id, cols, initial_hash)
    ws_meta["A5"], ws_meta["B5"] = "GENERATED_AT", datetime.now(timezone.utc).isoformat()
    ws_meta.sheet_state = "veryHidden"

    wb.properties.keywords = TEMPLATE_SIGNATURE
    wb.properties.category = TEMPLATE_CATEGORY

    out = io.BytesIO()
    wb.save(out)
    return out.getvalue()


# --------------------------------------------------------------------------- #
# Verificación de autenticidad
# --------------------------------------------------------------------------- #
def _reject(message: str) -> Tuple[bool, str, None]:
    return False, message, None


def validate_template_authenticity(uploaded_file) -> Tuple[bool, str, Optional[pd.DataFrame]]:
    """Comprueba en varias capas que el fichero sea la plantilla oficial modificada."""
    if uploaded_file is None:
        return _reject("No se ha seleccionado ningún archivo.")

    filename = (getattr(uploaded_file, "name", "") or "").lower()
    if not filename.endswith(".xlsx"):
        return _reject("Formato no admitido: solo se aceptan libros Excel con extensión '.xlsx'.")

    raw = uploaded_file.getvalue()
    if not raw:
        return _reject("El archivo está vacío.")
    if len(raw) > settings.max_upload_mb * 1024 * 1024:
        return _reject(f"El archivo supera el tamaño máximo permitido ({settings.max_upload_mb} MB).")

    # Capa 1: estructura OpenXML, macros, enlaces externos y tamaño descomprimido
    if not zipfile.is_zipfile(io.BytesIO(raw)):
        return _reject("El fichero no es un libro Excel (.xlsx) válido.")
    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as zf:
            entries = zf.infolist()
            names = [e.filename for e in entries]
            if "xl/workbook.xml" not in names:
                return _reject("Estructura interna del libro no válida.")
            if any("vbaProject" in n for n in names):
                return _reject("No se admiten libros con macros.")
            if any("externalLinks" in n for n in names):
                return _reject("No se admiten libros con enlaces externos.")
            if sum(e.file_size for e in entries) > MAX_UNCOMPRESSED_BYTES:
                return _reject("El contenido del libro excede el tamaño permitido.")
    except zipfile.BadZipFile:
        return _reject("No se ha podido verificar la estructura interna del fichero.")

    # Capa 2: apertura (openpyxl usa defusedxml si está instalado)
    try:
        wb = openpyxl.load_workbook(io.BytesIO(raw), data_only=True, read_only=False)
    except Exception:
        logger.warning("Excel no legible en carga masiva: %s", filename, exc_info=True)
        return _reject("El libro Excel está dañado o no es compatible.")

    # Capa 3: pestañas y metadatos del libro
    if set(wb.sheetnames) != {SHEET_DATA, SHEET_GUIDE, SHEET_META}:
        return _reject("Solo se acepta la plantilla oficial, sin pestañas añadidas ni eliminadas.")
    if wb.properties.category != TEMPLATE_CATEGORY or wb.properties.keywords != TEMPLATE_SIGNATURE:
        return _reject(
            "El fichero no corresponde a la plantilla oficial vigente. Descargue una nueva plantilla."
        )

    # Capa 4: firma HMAC
    ws_meta = wb[SHEET_META]
    file_sig = str(ws_meta["B1"].value or "").strip()
    template_id = str(ws_meta["B2"].value or "").strip()
    initial_hash = str(ws_meta["B3"].value or "").strip()
    file_hmac = str(ws_meta["B4"].value or "").strip()
    try:
        uuid.UUID(template_id)
    except ValueError:
        return _reject("Identificador de plantilla no válido o manipulado.")

    expected_cols = get_template_columns()
    expected_hmac = _compute_template_hmac(template_id, expected_cols, initial_hash)
    if file_sig != TEMPLATE_SIGNATURE or not file_hmac or not hmac.compare_digest(file_hmac, expected_hmac):
        return _reject(
            "La firma de autenticidad no coincide con la versión vigente. Descargue una nueva plantilla."
        )

    # Capa 5: cabeceras exactas
    ws_data = wb[SHEET_DATA]
    headers = [str(c.value).strip() if c.value is not None else "" for c in ws_data[1]]
    while headers and headers[-1] == "":
        headers.pop()
    if headers != expected_cols:
        return _reject(f"Se han modificado, añadido o eliminado columnas en la hoja '{SHEET_DATA}'.")

    # Capa 6: la plantilla debe contener datos nuevos
    if hmac.compare_digest(_hash_sheet_content(ws_data), initial_hash):
        return _reject("La plantilla está vacía. Rellene al menos una fila antes de importarla.")

    records: List[Dict[str, Any]] = []
    for excel_row, values in enumerate(
        ws_data.iter_rows(min_row=2, max_col=len(expected_cols), values_only=True), start=2
    ):
        cleaned = [str(v).strip() if v is not None else "" for v in values]
        if any(cleaned):
            rec = dict(zip(expected_cols, cleaned))
            rec["_excel_row"] = excel_row
            records.append(rec)
            if len(records) > settings.max_bulk_rows:
                return _reject(f"La plantilla supera el máximo de {settings.max_bulk_rows} filas por carga.")

    if not records:
        return _reject("No se han detectado filas cumplimentadas.")

    return True, f"Plantilla verificada ({len(records)} fila(s)).", pd.DataFrame(records)


# --------------------------------------------------------------------------- #
# Reglas de negocio por fila
# --------------------------------------------------------------------------- #
def _parse_bool_strict(raw: str) -> Optional[bool]:
    norm = (raw or "").strip().lower()
    if norm in ("true", "1", "si", "sí", "verdadero"):
        return True
    if norm in ("false", "0", "no", "falso"):
        return False
    return None


def _row_to_input(row: pd.Series) -> ValidationInput:
    def get(key: str) -> str:
        return str(row.get(cfg.get_col(key), "") or "").strip()

    return ValidationInput(
        id_validacion=get("COL_ID_VALIDACION"),
        table_name=get("COL_NOMBRE_TABLA"),
        rule_name=get("COL_NOMBRE_REGLA"),
        columns=get("COL_PARAM_COLUMNAS"),
        value=get("COL_PARAM_VALOR"),
        allowed_values=get("COL_PARAM_CONJUNTO"),
        expression=get("COL_PARAM_EXPRESION"),
        query=get("COL_PARAM_QUERY_SQL"),
        merge_columns=get("COL_PARAM_MERGE_COLUMNAS"),
        perimeter=get("COL_DEFINICION_PERIMETRO"),
        severity=get("COL_SEVERIDAD").upper(),
        owner=get("COL_OWNER"),
        tags=get("COL_ETIQUETAS") or DEFAULT_TAGS,
        is_active=_parse_bool_strict(get("COL_VALIDACION_ACTIVA")),
    )


def validate_bulk_business_rules(
    df_raw: pd.DataFrame, user_email: str
) -> Tuple[bool, pd.DataFrame, List[ValidationPayload], str]:
    """
    Returns:
        (todo_ok, diagnóstico_por_fila, payloads_válidos, aviso)
    """
    c_id = cfg.get_col("COL_ID_VALIDACION")
    warning = ""
    existing_db_ids = set()
    if db_backend.available:
        try:
            existing_db_ids = {i.lower() for i in db_backend.get_existing_validation_ids(df_raw[c_id].tolist())}
        except Exception:
            logger.exception("No se pudo comprobar duplicados en el catálogo.")
            warning = "No se ha podido comprobar si los identificadores ya existen en el catálogo."

    seen: Dict[str, int] = {}
    diagnostics: List[Dict[str, Any]] = []
    payloads: List[ValidationPayload] = []

    for _, row in df_raw.iterrows():
        excel_row = int(row.get("_excel_row", 0))
        data = _row_to_input(row)
        errors, payload = validate_and_build(data, user_email)

        id_key = data.id_validacion.lower()
        if id_key:
            if id_key in seen:
                errors.append(f"'{c_id}' duplicado en el Excel (ya aparece en la fila {seen[id_key]}).")
            else:
                seen[id_key] = excel_row
            if id_key in existing_db_ids:
                errors.append(f"'{c_id}' ('{data.id_validacion}') ya existe en el catálogo.")

        ok = not errors
        diagnostics.append({
            COL_EXCEL_ROW: excel_row,
            c_id: data.id_validacion or "(vacío)",
            cfg.get_col("COL_NOMBRE_TABLA"): data.table_name or "(vacío)",
            cfg.get_col("COL_NOMBRE_REGLA"): data.rule_name or "(vacío)",
            COL_STATUS: STATUS_OK if ok else STATUS_KO,
            COL_DETAIL: "Lista para insertar" if ok else " | ".join(errors),
        })
        if ok and payload is not None:
            payloads.append(payload)

    all_ok = len(df_raw) > 0 and len(payloads) == len(df_raw)
    return all_ok, pd.DataFrame(diagnostics), payloads, warning

