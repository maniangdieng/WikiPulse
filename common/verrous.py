"""Verrous partagés entre les requêtes de streaming d'une même session."""

import threading

# Le catalogue Iceberg local (SQLite) refuse deux écritures en même temps (SQLITE_BUSY, erreur 500).
# main.py lance plusieurs requêtes dans un seul processus : leurs MERGE passent un par un.
ECRITURE_ICEBERG = threading.Lock()
