"""
MAPEO DE ETIQUETAS FUNCIONALES
==============================
Traduce las constantes lógicas del sistema (``COL_ID_VALIDACION``...) a las
etiquetas que ve el usuario en formularios, plantilla Excel y mensajes.

La fuente es la hoja ``Mapeo_Validaciones`` de ``parametrizar_tabla.xlsx``
(columna ``Nombre_Columna_Excel``). Si el fichero no existe o falta alguna
clave, se usan las etiquetas por defecto definidas aquí.
"""
import logging
import threading
from pathlib import Path
from typing import Dict, Optional

import pandas as pd

from core.settings import settings

logger = logging.getLogger("app_dq")

SHEET_NAME = "Mapeo_Validaciones"
COLUMNS = ["Variable_Interna", "Nombre_Columna_Excel", "Descripcion"]

DEFAULT_LABELS: Dict[str, str] = {
    "COL_ID_VALIDACION": "ID de validación",
    "COL_ID_REGLA": "ID de regla",
    "COL_TIPO_REGLA": "Tipo de regla",
    "COL_NOMBRE_REGLA": "Regla de calidad",
    "COL_NOMBRE_TECNICO": "Nombre técnico",
    "COL_DESCRIPCION": "Descripción",
    "COL_DIMENSION_REGLA": "Dimensión de calidad",
    "COL_ID_TABLA": "ID de tabla",
    "COL_NOMBRE_TABLA": "Tabla",
    "COL_DOMINIO_TABLA": "Dominio de negocio",
    "COL_DEFINICION_PERIMETRO": "Filtro de perímetro",
    "COL_PARAM_COLUMNAS": "Columnas",
    "COL_PARAM_VALOR": "Valor de referencia",
    "COL_PARAM_VALOR_MIN": "Valor mínimo",
    "COL_PARAM_VALOR_MAX": "Valor máximo",
    "COL_PARAM_CONJUNTO": "Valores permitidos",
    "COL_PARAM_TIPO_DATO": "Tipo de dato",
    "COL_PARAM_EXPRESION": "Expresión SQL",
    "COL_PARAM_QUERY_SQL": "Consulta SQL",
    "COL_PARAM_MERGE_COLUMNAS": "Columnas de cruce",
    "COL_SEVERIDAD": "Severidad",
    "COL_OWNER": "Responsable",
    "COL_ETIQUETAS": "Etiquetas",
    "COL_ACTUALIZADO_POR": "Actualizado por",
    "COL_FECHA_ACTUALIZACION": "Fecha de actualización",
    "COL_VALIDACION_ACTIVA": "Validación activa",
    "COL_ESTADO": "Estado",
}


class ColumnMapping:
    """Gestor del mapeo constante lógica -> etiqueta funcional (thread-safe)."""

    def __init__(self, path: Path):
        self.path = path
        self._lock = threading.Lock()
        self._labels: Dict[str, str] = dict(DEFAULT_LABELS)
        self._descriptions: Dict[str, str] = {}
        self.reload()

    def reload(self) -> None:
        labels = dict(DEFAULT_LABELS)
        descriptions: Dict[str, str] = {}
        try:
            if self.path.exists():
                df = pd.read_excel(self.path, sheet_name=SHEET_NAME, dtype=str).fillna("")
                if "Descripcion" not in df.columns:
                    df["Descripcion"] = ""
                for key, label, desc in zip(
                    df["Variable_Interna"], df["Nombre_Columna_Excel"], df["Descripcion"]
                ):
                    key, label, desc = str(key).strip(), str(label).strip(), str(desc).strip()
                    if key and label:
                        labels[key] = label
                    if key and desc:
                        descriptions[key] = desc
        except Exception:
            logger.exception("No se pudo leer %s; se usan etiquetas por defecto.", self.path.name)
        with self._lock:
            self._labels = labels
            self._descriptions = descriptions

    def get_col(self, key: str) -> str:
        """Etiqueta funcional de una constante lógica."""
        return self._labels.get(key, key)

    def help(self, key: str) -> Optional[str]:
        """Descripción funcional del campo (se usa como ayuda contextual)."""
        return self._descriptions.get(key) or None


cfg = ColumnMapping(settings.mapping_file)
