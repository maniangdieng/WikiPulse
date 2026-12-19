# Image de l'API FastAPI (#29). python:3.12-slim existe en linux/arm64 (VM Oracle Ampere A1).
FROM python:3.12.8-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app

COPY api/requirements.txt api/requirements.txt
RUN pip install --no-cache-dir --default-timeout=100 --retries 5 -r api/requirements.txt

COPY api/ api/

# Utilisateur sans droits : l'API n'a besoin d'écrire nulle part
RUN useradd --system --no-create-home api
USER api

EXPOSE 8000
# Un seul processus : le plafond mémoire du conteneur est de 100 Mo
CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"]
