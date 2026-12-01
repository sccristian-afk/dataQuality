"""
METADATOS MAESTROS
==================
Tablas de negocio soportadas y catálogo de reglas de calidad (DQX).
Es la única fuente de verdad para formularios, plantilla Excel y validaciones.
"""
from dataclasses import dataclass
from typing import Dict, FrozenSet

SEVERITIES = ("WARNING", "CRITICAL", "INFO")
STATUS_DRAFT = "Draft"
STATUS_APPROVED = "Approve"
DEFAULT_OWNER = "Línea Directa DQ"
DEFAULT_TAGS = "Testing"

# Parámetros que puede requerir una regla
P_COLUMNS = "columns"
P_VALUE = "value"
P_ALLOWED = "allowed"
P_EXPRESSION = "expression"
P_QUERY = "query"
P_MERGE = "merge"


@dataclass(frozen=True)
class TableDefinition:
    table_id: str
    domain: str
    technical_name: str


@dataclass(frozen=True)
class RuleDefinition:
    rule_id: str
    technical_name: str
    dimension: str
    required_params: FrozenSet[str]
    description: str = ""
    # Etiqueta y ejemplo específicos para el parámetro "valor" (si aplica)
    value_label: str = ""
    value_placeholder: str = ""
    example: str = ""

    def requires(self, param: str) -> bool:
        return param in self.required_params


MAESTRO_TABLAS: Dict[str, TableDefinition] = {
    "Sociedades": TableDefinition(
        table_id="MD01",
        domain="Estrategia Empresarial",
        technical_name="`dp-common`.public.masters_companies",
    ),
    "Cost Center": TableDefinition(
        table_id="MD02",
        domain="Gestión Económica Financiera",
        technical_name="dp_sap_costcenter.`dp_costcenter_srv:v1`.4tl_cp_gen_cost_center_dbx",
    ),
}

MAESTRO_REGLAS: Dict[str, RuleDefinition] = {
    "No vacío": RuleDefinition(
        rule_id="RE007", technical_name="is_not_empty", dimension="Completitud",
        required_params=frozenset({P_COLUMNS}),
        description="Comprueba que la columna no contenga valores nulos ni vacíos.",
        example="vat_id",
    ),
    "Duplicados": RuleDefinition(
        rule_id="RE004", technical_name="is_unique", dimension="Unicidad",
        required_params=frozenset({P_COLUMNS}),
        description="Comprueba que la combinación de columnas no se repita.",
        example="id_registro",
    ),
    "Formato (regex)": RuleDefinition(
        rule_id="RE001", technical_name="regex_match", dimension="Exactitud",
        required_params=frozenset({P_COLUMNS, P_VALUE}),
        description="Comprueba que el valor cumpla una expresión regular.",
        value_label="Expresión regular",
        value_placeholder="Ej: ^[A-Za-z]{2}[0-9]{2}$",
        example="Valor de referencia: ^[A-Z]{2}$",
    ),
    "Lista de valores": RuleDefinition(
        rule_id="RE003", technical_name="is_in_list", dimension="Validez",
        required_params=frozenset({P_COLUMNS, P_ALLOWED}),
        description="Comprueba que el valor pertenezca a una lista cerrada.",
        example="Valores permitidos: EUR, USD",
    ),
    "Expresión SQL (por fila)": RuleDefinition(
        rule_id="RE005", technical_name="sql_expression", dimension="Consistencia",
        required_params=frozenset({P_EXPRESSION}),
        description="Evalúa una condición SQL booleana sobre cada fila.",
        example="monto > 0 AND status = 'ACTIVO'",
    ),
    "Query completa": RuleDefinition(
        rule_id="RE006", technical_name="sql_query", dimension="Consistencia",
        required_params=frozenset({P_QUERY, P_MERGE}),
        description="Ejecuta una consulta SQL completa y cruza el resultado.",
        example="SELECT id FROM tabla WHERE ...",
    ),
    "Comparar tablas": RuleDefinition(
        rule_id="RE002", technical_name="compare_datasets", dimension="Integridad",
        required_params=frozenset({P_COLUMNS, P_VALUE, P_MERGE}),
        description="Compara la tabla con otra tabla de referencia.",
        value_label="Tabla de destino",
        value_placeholder="Ej: `dp-common`.public.masters_companies",
        example="Valor de referencia: catalogo.esquema.tabla_destino",
    ),
}
