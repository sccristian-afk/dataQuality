"""Servicios de acceso a datos. Expone una única instancia compartida del backend."""
from core.settings import settings
from services.databricks_backend import (
    DatabricksBackend,
    LakebaseUnavailableError,
    DuplicateValidationError,
)

# Instancia única: la creación es ligera (la conexión real es perezosa)
db_backend = DatabricksBackend(settings)

__all__ = ["db_backend", "DatabricksBackend", "LakebaseUnavailableError", "DuplicateValidationError"]
