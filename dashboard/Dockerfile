# build from the repo root: docker build -f dashboard/Dockerfile .
FROM python:3.12-slim
ENV PYTHONPATH=/app GH_DATA_DIR=/app/data
WORKDIR /app
COPY dashboard/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY dashboard/ .
# simulator code and route data, used by the "Run scenario" demo buttons
COPY pipeline/gh ./gh
COPY data ./data
ENV DASHBOARD_PORT=8080
EXPOSE 8080
CMD ["python", "app.py"]
