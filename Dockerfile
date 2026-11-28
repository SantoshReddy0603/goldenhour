FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app GH_DATA_DIR=/app/data
WORKDIR /app

COPY pipeline/requirements.txt pipeline/wheel[s] ./
# pre-downloaded wheels in pipeline/wheels let the image build without reaching PyPI
RUN if ls *.whl >/dev/null 2>&1; then pip install --no-cache-dir --no-index --find-links . -r requirements.txt; \
    else pip install --no-cache-dir -r requirements.txt; fi && rm -f *.whl

COPY pipeline/gh ./gh
COPY data ./data

# ROLE = normalizer | detector | dispatcher | simulator
ENV ROLE=normalizer
CMD ["python", "-m", "gh.main"]
