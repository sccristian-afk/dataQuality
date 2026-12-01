"""
Genera el hash PBKDF2-SHA256 de una contraseña para core/auth.py.

Uso (desde la carpeta app_dq):
    python tools/generate_password_hash.py
"""
import getpass
import secrets
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from core.auth import hash_password  # noqa: E402


def main() -> None:
    password = getpass.getpass("Nueva contraseña: ")
    if password != getpass.getpass("Repetir contraseña: "):
        sys.exit("Las contraseñas no coinciden.")
    if len(password) < 8:
        sys.exit("La contraseña debe tener al menos 8 caracteres.")
    print(hash_password(password, secrets.token_hex(16)))


if __name__ == "__main__":
    main()
