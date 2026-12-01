"""
REGISTRO DE VISTAS
==================
Define las pantallas disponibles, los perfiles autorizados y si aparecen en
la barra lateral. ``app.py`` construye la navegación a partir de este registro.
"""
from dataclasses import dataclass
from typing import Callable, Dict, Optional, Tuple

from core.roles import ROLE_ADMIN, ROLE_OWNER, ROLE_USER
from ui_logic.session import (
    VIEW_ALTA, VIEW_CATALOGO, VIEW_CONFIGURACION, VIEW_EJECUCION, VIEW_PROFILING,
)
from views import alta_validaciones, catalogo_reglas, configuracion, ejecucion_carga_masiva, profiling


@dataclass(frozen=True)
class ViewDefinition:
    title: str
    render_func: Callable[[], None]
    allowed_roles: Optional[Tuple[str, ...]] = None
    show_in_sidebar: bool = True

    def is_allowed(self, role: str) -> bool:
        return self.allowed_roles is None or role in self.allowed_roles


_DATA_ROLES = (ROLE_USER, ROLE_OWNER)

# El alta de validaciones es exclusiva del perfil User; el Owner las aprueba.
REGISTERED_VIEWS: Dict[str, ViewDefinition] = {
    VIEW_ALTA: ViewDefinition(VIEW_ALTA, alta_validaciones.render, (ROLE_USER,)),
    VIEW_EJECUCION: ViewDefinition(VIEW_EJECUCION, ejecucion_carga_masiva.render, (ROLE_USER,),
                                   show_in_sidebar=False),
    VIEW_CATALOGO: ViewDefinition(VIEW_CATALOGO, catalogo_reglas.render, _DATA_ROLES),
    VIEW_PROFILING: ViewDefinition(VIEW_PROFILING, profiling.render, _DATA_ROLES),
    VIEW_CONFIGURACION: ViewDefinition(VIEW_CONFIGURACION, configuracion.render, (ROLE_ADMIN,)),
}
