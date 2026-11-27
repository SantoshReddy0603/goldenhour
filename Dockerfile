FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app GH_DATA_DIR=/app/data
WORKDIR /app

COPY pipeline/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY pipeline/gh ./gh
COPY data ./data

# ROLE = normalizer | detector | dispatcher | simulator
ENV ROLE=normalizer
CMD ["python", "-m", "gh.main"]
