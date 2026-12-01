"""
MODELOS DE DATOS (DTOs)
=======================
Clases tipadas que viajan entre la interfaz, la lógica de negocio y el backend.
"""
from dataclasses import dataclass
from typing import Optional


@dataclass(frozen=True)
class UserSession:
    """Identidad y permisos del usuario autenticado."""
    email: str
    role: str
    full_name: str


@dataclass
class ValidationInput:
    """
    Datos en bruto de una validación tal como los introduce el usuario
    (formulario individual o fila de la plantilla Excel).
    """
    id_validacion: str = ""
    table_name: str = ""
    rule_name: str = ""
    columns: str = ""
    value: str = ""
    allowed_values: str = ""
    expression: str = ""
    query: str = ""
    merge_columns: str = ""
    perimeter: str = ""
    severity: str = ""
    owner: str = ""
    tags: str = ""
    is_active: Optional[bool] = True


@dataclass
class ValidationPayload:
    """Validación ya verificada y enriquecida, lista para persistir."""
    id_validacion: str
    rule_id: str
    technical_rule: str
    table_id: str
    domain: str
    severity: str
    owner: str
    user_email: str
    is_active: bool = True
    perimeter: str = ""
    columns_str: str = ""
    param_val: str = ""
    param_range: str = ""
    param_expr: str = ""
    param_query: str = ""
    param_merge: str = ""
    tags_str: str = "Testing"
    status: str = "Draft"
