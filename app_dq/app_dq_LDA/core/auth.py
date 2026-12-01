"""
AUTENTICACIÓN LOCAL
===================
Usuarios de la aplicación definidos en código mientras no exista la tabla de
usuarios en Lakebase.

Las contraseñas NO se guardan en claro: se almacena un hash PBKDF2-SHA256 con
sal aleatoria y 600.000 iteraciones. Para cambiar una contraseña:

    python tools/generate_password_hash.py

y se sustituye el valor ``password_hash`` del usuario correspondiente.
"""
import hashlib
import hmac
from dataclasses import dataclass
from typing import Dict, Optional

from core.models import UserSession
from core.roles import ROLE_ADMIN, ROLE_OWNER, ROLE_USER

_HASH_ALGORITHM = "pbkdf2_sha256"
_DEFAULT_ITERATIONS = 600_000


@dataclass(frozen=True)
class LocalUser:
    email: str
    role: str
    full_name: str
    password_hash: str


_USERS = (
    LocalUser(
        email="saeusr@lineadirecta.es",
        role=ROLE_USER,
        full_name="SAE User",
        password_hash=(
            "pbkdf2_sha256$600000$f5fdecb226dace91e6e41c055b863217$"
            "ddfd0c0171165f9647fdb76757173a48a98c6847aee6723fa91470f42857021d"
        ),
    ),
    LocalUser(
        email="saeown@lineadirecta.es",
        role=ROLE_OWNER,
        full_name="SAE Owner",
        password_hash=(
            "pbkdf2_sha256$600000$9c300aaebb9991157cedaaba25f17c2d$"
            "2226563be587ec5f33ec7cc57d0c18ac999791966b32a145ff6c5eab0a4b258b"
        ),
    ),
    LocalUser(
        email="saeadm@lineadirecta.es",
        role=ROLE_ADMIN,
        full_name="SAE Admin",
        password_hash=(
            "pbkdf2_sha256$600000$21e8dc5dfbcc4f4ba618af6f6f69b905$"
            "76e33f8f990786ac6f27227d0a8f2e7ab4b33b25dfe5146abde8af1faacda6f2"
        ),
    ),
)

USERS: Dict[str, LocalUser] = {u.email.lower(): u for u in _USERS}

# Hash ficticio para igualar tiempos de respuesta cuando el usuario no existe
_DUMMY_HASH = _USERS[0].password_hash


def hash_password(password: str, salt_hex: str, iterations: int = _DEFAULT_ITERATIONS) -> str:
    digest = hashlib.pbkdf2_hmac(
        "sha256", password.encode("utf-8"), bytes.fromhex(salt_hex), iterations
    ).hex()
    return f"{_HASH_ALGORITHM}${iterations}${salt_hex}${digest}"


def verify_password(password: str, encoded: str) -> bool:
    try:
        algorithm, iterations, salt_hex, expected = encoded.split("$")
        if algorithm != _HASH_ALGORITHM:
            return False
        candidate = hash_password(password, salt_hex, int(iterations)).split("$")[-1]
        return hmac.compare_digest(candidate, expected)
    except (ValueError, TypeError):
        return False


def authenticate(email: str, password: str) -> Optional[UserSession]:
    """Devuelve la sesión del usuario si las credenciales son correctas."""
    user = USERS.get((email or "").strip().lower())
    # Se calcula siempre el hash para no revelar por tiempos si el usuario existe
    is_valid = verify_password(password or "", user.password_hash if user else _DUMMY_HASH)
    if user and is_valid:
        return UserSession(email=user.email, role=user.role, full_name=user.full_name)
    return None
