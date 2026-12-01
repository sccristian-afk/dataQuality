"""
PERFILES DE ACCESO
==================
Constantes de rol usadas en toda la aplicación (evita literales repetidos).
"""
ROLE_USER = "User"
ROLE_OWNER = "Owner"
ROLE_ADMIN = "Admin"

ALL_ROLES = (ROLE_USER, ROLE_OWNER, ROLE_ADMIN)

# Descripción corta que acompaña al perfil en la barra lateral
ROLE_DESCRIPTIONS = {
    ROLE_USER: "Alta y consulta de validaciones",
    ROLE_OWNER: "Aprobación y gestión del catálogo",
    ROLE_ADMIN: "Administración de la plataforma",
}
