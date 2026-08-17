FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY pipeline/ pipeline/
COPY agents/ agents/
COPY scripts/ scripts/
COPY evals/ evals/
COPY tests/ tests/
COPY config/ config/
COPY data/ data/

ENV WAREHOUSE_PATH=/app/warehouse/tickets.duckdb
CMD ["python", "-m", "pipeline.main", "run"]
