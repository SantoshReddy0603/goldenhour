FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app GH_DATA_DIR=/app/data
WORKDIR /app

COPY pipeline/requirements.txt pipeline/wheel[s] ./
COPY dashboard/requirements.txt ./dashboard-requirements.txt
# pre-downloaded wheels in pipeline/wheels let the image build without reaching PyPI
RUN if ls *.whl >/dev/null 2>&1; then pip install --no-cache-dir --no-index --find-links . -r requirements.txt -r dashboard-requirements.txt; \
    else pip install --no-cache-dir -r requirements.txt -r dashboard-requirements.txt; fi && rm -f *.whl

COPY pipeline/gh ./gh
COPY data ./data
COPY dashboard ./dashboard

# ROLE = normalizer | detector | dispatcher | simulator | dashboard
# dashboard: the control room as a Condense output connector, reading the live topics and serving HTTP on DASHBOARD_PORT
ENV ROLE=normalizer DASHBOARD_PORT=8080
EXPOSE 8080
CMD ["sh", "-c", "if [ \"$ROLE\" = dashboard ]; then cd dashboard && exec python app.py; else exec python -m gh.main; fi"]
