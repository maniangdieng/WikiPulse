"""Pseudonymisation du champ `user` (HMAC-SHA256, conventions §6).

Seule implémentation du projet, partagée par le producteur, le streaming et le batch :
avec la même clé PSEUDO_SALT, un utilisateur a le même `user_hash` partout.
Python pur, sans dépendance Spark.
"""

from __future__ import annotations

import hashlib
import hmac

from common.config import sel_pseudonymisation


def pseudonymiser(user: str | None) -> str | None:
    """Hash hexadécimal (64 caractères) du pseudonyme ou de l'IP ; None si `user` est absent.

    Lève RuntimeError si PSEUDO_SALT n'est pas renseignée.
    """
    if user is None:
        return None
    return hmac.new(sel_pseudonymisation(), user.encode("utf-8"), hashlib.sha256).hexdigest()
