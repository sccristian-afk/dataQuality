"""
UTILIDADES SQL SEGURAS
======================
Escapado de literales e identificadores para Databricks SQL (Spark SQL).
Toda interpolación de valores en SQL de la aplicación pasa por aquí.
"""
import re
from typing import List, Optional

# Parte de un identificador: entre backticks (sin backticks internos) o "desnudo"
_QUOTED_PART = r"`[^`\x00-\x1f]{1,255}`"
_BARE_PART = r"[A-Za-z0-9_\-]{1,255}"
_PART_RE = re.compile(rf"(?:{_QUOTED_PART}|{_BARE_PART})")
_TABLE_RE = re.compile(rf"^{_PART_RE.pattern}(?:\.{_PART_RE.pattern}){{0,2}}$")


def sql_string_literal(value: Optional[object]) -> str:
    """
    Convierte un valor en un literal de cadena Spark SQL seguro.
    Se escapan barra invertida, comilla simple y caracteres de control,
    de modo que el valor nunca puede cerrar el literal.
    """
    if value is None:
        return "''"
    text = (
        str(value)
        .replace("\x00", "")
        .replace("\\", "\\\\")
        .replace("'", "\\'")
        .replace("\n", "\\n")
        .replace("\r", "\\r")
        .replace("\t", "\\t")
    )
    return f"'{text}'"


def sql_string_array(values: List[str]) -> str:
    """Literal ``array('a', 'b')``. Lista vacía -> ``array()`` tipado como cadena."""
    if not values:
        return "CAST(array() AS ARRAY<STRING>)"
    return "array(" + ", ".join(sql_string_literal(v) for v in values) + ")"


def quote_identifier(name: str) -> str:
    """Entrecomilla un identificador simple (p. ej. columna) con backticks."""
    return "`" + str(name).replace("`", "``") + "`"


def parse_table_identifier(table_name: str) -> str:
    """
    Valida un nombre de tabla de 1 a 3 partes (``catalogo.esquema.tabla``) y lo
    devuelve normalizado con cada parte entre backticks.

    Raises:
        ValueError: si el identificador no es válido o contiene caracteres peligrosos.
    """
    clean = (table_name or "").strip()
    if not clean or not _TABLE_RE.match(clean):
        raise ValueError(f"Identificador de tabla no válido: {table_name!r}")
    parts = []
    for part in _PART_RE.findall(clean):
        inner = part[1:-1] if part.startswith("`") else part
        parts.append(quote_identifier(inner))
    return ".".join(parts)


def split_csv(text: str) -> List[str]:
    """Divide una cadena separada por comas descartando vacíos."""
    return [item.strip() for item in (text or "").split(",") if item.strip()]
