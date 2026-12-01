"""
CONFIGURACIÓN DE ENTORNO
========================
Punto único de configuración de la aplicación. Todos los valores se leen de
variables de entorno (definidas en ``app.yaml``) para poder promocionar el
mismo código entre entornos sin tocar Python.

Variables soportadas
--------------------
DQ_LAKEBASE_ENABLED     "true" para activar la conexión a Lakebase (por defecto: false).
DQ_CATALOG              Catálogo de Unity Catalog de Lakebase.
DQ_SCHEMA               Esquema donde residen las tablas de gobierno DQ.
DQ_VALIDATIONS_TABLE    Tabla del catálogo de validaciones (por defecto: dq_validations_catalog).
DQ_PROFILING_TABLE      Tabla con los resultados de profiling ya calculados (por defecto: dq_profiling_history).
DQ_WAREHOUSE_ID         ID del SQL Warehouse (recomendado: recurso "sql-warehouse" de la App).
DQ_TEMPLATE_SECRET      Clave HMAC de firma de plantillas Excel (recomendado: secreto de Databricks).
DQ_SESSION_TIMEOUT_MIN  Minutos de inactividad antes de cerrar sesión (por defecto: 60).
"""
import logging
import os
import re
from dataclasses import dataclass
from pathlib import Path

logger = logging.getLogger("app_dq")

APP_DIR = Path(__file__).resolve().parent.parent

# Identificador SQL simple (catálogo / esquema / tabla). Se permiten guiones
# porque siempre se emiten entre backticks.
_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9_\-]{1,128}$")

# Clave solo para desarrollo. En producción debe definirse DQ_TEMPLATE_SECRET.
_DEV_TEMPLATE_SECRET = "LineaDirecta_DQ_Template_DEV_ONLY"


def _env_str(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in ("1", "true", "yes", "si", "sí", "on")


def _env_int(name: str, default: int, minimum: int = 1) -> int:
    try:
        return max(minimum, int(_env_str(name, str(default))))
    except ValueError:
        logger.warning("Valor no numérico en %s; se usa %s.", name, default)
        return default


def _env_identifier(name: str, default: str = "") -> str:
    value = _env_str(name, default)
    if value and not _IDENTIFIER_RE.match(value):
        logger.error("Identificador no válido en %s=%r. Se ignora.", name, value)
        return ""
    return value


@dataclass(frozen=True)
class Settings:
    # --- Conexión a Lakebase -------------------------------------------------
    lakebase_enabled: bool
    catalog: str
    schema: str
    validations_table: str
    profiling_table: str
    warehouse_id: str

    # --- Seguridad ------------------------------------------------------------
    template_secret: str
    template_secret_is_default: bool
    session_timeout_minutes: int
    max_login_attempts: int = 5
    login_lockout_seconds: int = 60

    # --- Carga masiva -----------------------------------------------------------
    max_upload_mb: int = 5
    max_bulk_rows: int = 500

    # --- Interfaz -------------------------------------------------------------
    # El botón "Actualizar catálogo" se mantiene en el código pero oculto.
    # Basta con poner True para volver a mostrarlo.
    show_catalog_refresh_button: bool = False

    # Fichero de mapeo de etiquetas (gestionado desde la vista Configuración)
    mapping_file: Path = APP_DIR / "parametrizar_tabla.xlsx"

    @property
    def lakebase_ready(self) -> bool:
        """True solo si Lakebase está activado y la ubicación está configurada."""
        return self.lakebase_enabled and bool(self.catalog) and bool(self.schema)

    def qualified(self, table: str) -> str:
        """Nombre totalmente cualificado y entrecomillado de una tabla de gobierno."""
        catalog = self.catalog or "catalogo_pendiente"
        schema = self.schema or "esquema_pendiente"
        return f"`{catalog}`.`{schema}`.`{table}`"

    @property
    def validations_fqn(self) -> str:
        return self.qualified(self.validations_table)

    @property
    def profiling_fqn(self) -> str:
        return self.qualified(self.profiling_table)

    @classmethod
    def from_env(cls) -> "Settings":
        secret = _env_str("DQ_TEMPLATE_SECRET")
        settings = cls(
            lakebase_enabled=_env_bool("DQ_LAKEBASE_ENABLED", False),
            catalog=_env_identifier("DQ_CATALOG"),
            schema=_env_identifier("DQ_SCHEMA"),
            validations_table=_env_identifier("DQ_VALIDATIONS_TABLE", "dq_validations_catalog")
            or "dq_validations_catalog",
            profiling_table=_env_identifier("DQ_PROFILING_TABLE", "dq_profiling_history")
            or "dq_profiling_history",
            warehouse_id=_env_str("DQ_WAREHOUSE_ID"),
            template_secret=secret or _DEV_TEMPLATE_SECRET,
            template_secret_is_default=not secret,
            session_timeout_minutes=_env_int("DQ_SESSION_TIMEOUT_MIN", 60),
        )
        if settings.template_secret_is_default:
            logger.warning(
                "DQ_TEMPLATE_SECRET no definido: se usa la clave de desarrollo para firmar plantillas."
            )
        if settings.lakebase_enabled and not settings.lakebase_ready:
            logger.error("DQ_LAKEBASE_ENABLED=true pero faltan DQ_CATALOG y/o DQ_SCHEMA.")
        return settings


settings = Settings.from_env()
