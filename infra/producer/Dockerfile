FROM python:3.12.8-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

RUN pip install --no-cache-dir requests==2.32.3 sseclient-py==1.8.0 confluent-kafka==2.12.2

# Utilisateur non root ; /app/archive lui appartient (le volume Docker en hérite)
RUN useradd --system --uid 10001 --no-create-home collecteur \
    && mkdir -p /app/archive \
    && chown collecteur /app/archive

COPY common/ ./common/
COPY ingestion/ ./ingestion/

USER collecteur

CMD ["python", "-m", "ingestion.collecteur_eventstreams"]