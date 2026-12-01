FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY src ./src
COPY scripts ./scripts
COPY cypher ./cypher
COPY data ./data

EXPOSE 8000
CMD ["uvicorn", "m2.api:app", "--host", "0.0.0.0", "--port", "8000"]
