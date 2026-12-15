FROM python:3.11-slim

WORKDIR /app

COPY common/ ./common/
COPY ingestion/ ./ingestion/

RUN pip install --no-cache-dir requests sseclient-py kafka-python

CMD ["python", "-m", "ingestion.collecteur_eventstreams"]
