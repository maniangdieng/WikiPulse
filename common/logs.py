"""Journalisation homogène pour tous les scripts (une ligne par message, horodatage UTC)."""

from __future__ import annotations

import logging
import os
import sys
import time

FORMAT = "%(asctime)sZ %(levelname)-7s %(name)s | %(message)s"


def get_logger(nom: str) -> logging.Logger:
    """Logger prêt à l'emploi. Niveau réglable avec LOG_LEVEL (INFO par défaut).

    Ne jamais journaliser un pseudonyme, une IP, un mot de passe ou le contenu de .env.
    """
    logger = logging.getLogger(nom)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        formatter = logging.Formatter(FORMAT, datefmt="%Y-%m-%dT%H:%M:%S")
        formatter.converter = time.gmtime
        handler.setFormatter(formatter)
        logger.addHandler(handler)
        logger.propagate = False
    logger.setLevel(os.environ.get("LOG_LEVEL", "INFO").upper())
    return logger
