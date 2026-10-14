# Python services: collector loop, bronze-bridge, prediction worker, API (local runs). Lambdas use the same modules.
FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY collector collector
COPY bridge bridge
COPY features features
COPY serving serving
COPY schemas schemas
