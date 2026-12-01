"""
REGLAS DE NEGOCIO DE VALIDACIONES
=================================
Comprobaciones compartidas por el alta individual y la carga masiva, para que
ambos canales apliquen exactamente los mismos criterios.
"""
import re
from typing import List, Optional, Tuple

from core.catalog_metadata import (
    DEFAULT_TAGS, MAESTRO_REGLAS, MAESTRO_TABLAS, P_ALLOWED, P_COLUMNS,
    P_EXPRESSION, P_MERGE, P_QUERY, P_VALUE, SEVERITIES, STATUS_DRAFT,
    RuleDefinition,
)
from core.column_mapping import cfg
from core.models import ValidationInput, ValidationPayload
from core.sql_utils import parse_table_identifier, split_csv

ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
COLUMN_RE = re.compile(r"^[\w.\- ]{1,255}$")
QUERY_RE = re.compile(r"^\s*(SELECT|WITH)\b", flags=re.IGNORECASE)

MAX_SHORT_TEXT = 255
MAX_LONG_TEXT = 8000


def value_label(rule: Optional[RuleDefinition]) -> str:
    """Etiqueta del parámetro 'valor' adaptada a la regla."""
    if rule and rule.value_label:
        return rule.value_label
    return cfg.get_col("COL_PARAM_VALOR")


def _check_columns(text: str, label: str, errors: List[str]) -> None:
    invalid = [c for c in split_csv(text) if not COLUMN_RE.match(c)]
    if invalid:
        errors.append(f"'{label}' contiene nombres de columna no válidos: {', '.join(invalid)}.")


def validate_input(data: ValidationInput) -> List[str]:
    """Devuelve la lista de errores (vacía si la validación es correcta)."""
    errors: List[str] = []
    lbl = cfg.get_col

    # --- Campos generales ---------------------------------------------------
    if not data.id_validacion:
        errors.append(f"'{lbl('COL_ID_VALIDACION')}' es obligatorio.")
    elif not ID_RE.match(data.id_validacion):
        errors.append(
            f"'{lbl('COL_ID_VALIDACION')}' solo admite letras, números, '-' y '_' (máx. 64 caracteres)."
        )

    if not data.table_name:
        errors.append(f"'{lbl('COL_NOMBRE_TABLA')}' es obligatorio.")
    elif data.table_name not in MAESTRO_TABLAS:
        errors.append(
            f"'{lbl('COL_NOMBRE_TABLA')}' ('{data.table_name}') no es válida. "
            f"Opciones: {', '.join(MAESTRO_TABLAS)}."
        )

    rule = MAESTRO_REGLAS.get(data.rule_name)
    if not data.rule_name:
        errors.append(f"'{lbl('COL_NOMBRE_REGLA')}' es obligatoria.")
    elif rule is None:
        errors.append(
            f"'{lbl('COL_NOMBRE_REGLA')}' ('{data.rule_name}') no es válida. "
            f"Opciones: {', '.join(MAESTRO_REGLAS)}."
        )

    if not data.severity:
        errors.append(f"'{lbl('COL_SEVERIDAD')}' es obligatoria.")
    elif data.severity not in SEVERITIES:
        errors.append(f"'{lbl('COL_SEVERIDAD')}' debe ser {', '.join(SEVERITIES)}.")

    if not data.owner:
        errors.append(f"'{lbl('COL_OWNER')}' es obligatorio.")
    elif len(data.owner) > MAX_SHORT_TEXT:
        errors.append(f"'{lbl('COL_OWNER')}' supera los {MAX_SHORT_TEXT} caracteres.")

    if len(data.tags) > MAX_SHORT_TEXT:
        errors.append(f"'{lbl('COL_ETIQUETAS')}' supera los {MAX_SHORT_TEXT} caracteres.")

    if data.is_active is None:
        errors.append(f"'{lbl('COL_VALIDACION_ACTIVA')}' debe ser True o False.")

    if data.perimeter:
        if ";" in data.perimeter:
            errors.append(f"'{lbl('COL_DEFINICION_PERIMETRO')}' no puede contener ';'.")
        if len(data.perimeter) > MAX_LONG_TEXT:
            errors.append(f"'{lbl('COL_DEFINICION_PERIMETRO')}' es demasiado largo.")

    # --- Parámetros específicos de la regla ------------------------------------
    if rule is not None:
        if rule.requires(P_COLUMNS):
            if not data.columns:
                errors.append(f"La regla '{data.rule_name}' exige indicar '{lbl('COL_PARAM_COLUMNAS')}'.")
            else:
                _check_columns(data.columns, lbl("COL_PARAM_COLUMNAS"), errors)

        if rule.requires(P_VALUE):
            v_label = value_label(rule)
            if not data.value:
                errors.append(f"La regla '{data.rule_name}' exige indicar '{v_label}'.")
            elif rule.technical_name == "regex_match":
                try:
                    re.compile(data.value)
                except re.error as rx_err:
                    errors.append(f"'{v_label}' no es una expresión regular válida: {rx_err}.")
            elif rule.technical_name == "compare_datasets":
                try:
                    parse_table_identifier(data.value)
                except ValueError:
                    errors.append(f"'{v_label}' no es un nombre de tabla válido (catalogo.esquema.tabla).")

        if rule.requires(P_ALLOWED) and not split_csv(data.allowed_values):
            errors.append(
                f"La regla '{data.rule_name}' exige indicar '{lbl('COL_PARAM_CONJUNTO')}' separados por comas."
            )

        if rule.requires(P_EXPRESSION):
            if not data.expression:
                errors.append(f"La regla '{data.rule_name}' exige indicar '{lbl('COL_PARAM_EXPRESION')}'.")
            elif ";" in data.expression:
                errors.append(f"'{lbl('COL_PARAM_EXPRESION')}' no puede contener ';'.")

        if rule.requires(P_QUERY):
            if not data.query:
                errors.append(f"La regla '{data.rule_name}' exige indicar '{lbl('COL_PARAM_QUERY_SQL')}'.")
            elif not QUERY_RE.match(data.query) or ";" in data.query:
                errors.append(f"'{lbl('COL_PARAM_QUERY_SQL')}' debe ser una consulta SELECT/WITH sin ';'.")
            elif len(data.query) > MAX_LONG_TEXT:
                errors.append(f"'{lbl('COL_PARAM_QUERY_SQL')}' es demasiado larga.")

        if rule.requires(P_MERGE):
            if not data.merge_columns:
                errors.append(
                    f"La regla '{data.rule_name}' exige indicar '{lbl('COL_PARAM_MERGE_COLUMNAS')}'."
                )
            else:
                _check_columns(data.merge_columns, lbl("COL_PARAM_MERGE_COLUMNAS"), errors)

    return errors


def build_payload(data: ValidationInput, user_email: str) -> ValidationPayload:
    """
    Construye el payload persistible. Solo se copian los parámetros que la regla
    utiliza, para no guardar restos de campos que no aplican.
    """
    rule = MAESTRO_REGLAS[data.rule_name]
    table = MAESTRO_TABLAS[data.table_name]

    def keep(param: str, value: str) -> str:
        return value if rule.requires(param) else ""

    return ValidationPayload(
        id_validacion=data.id_validacion,
        rule_id=rule.rule_id,
        technical_rule=rule.technical_name,
        table_id=table.table_id,
        domain=table.domain,
        severity=data.severity,
        owner=data.owner,
        user_email=user_email,
        is_active=bool(data.is_active),
        perimeter=data.perimeter,
        columns_str=keep(P_COLUMNS, data.columns),
        param_val=keep(P_VALUE, data.value),
        param_range=keep(P_ALLOWED, data.allowed_values),
        param_expr=keep(P_EXPRESSION, data.expression),
        param_query=keep(P_QUERY, data.query),
        param_merge=keep(P_MERGE, data.merge_columns),
        tags_str=data.tags or DEFAULT_TAGS,
        status=STATUS_DRAFT,
    )


def validate_and_build(
    data: ValidationInput, user_email: str
) -> Tuple[List[str], Optional[ValidationPayload]]:
    errors = validate_input(data)
    return errors, (None if errors else build_payload(data, user_email))
