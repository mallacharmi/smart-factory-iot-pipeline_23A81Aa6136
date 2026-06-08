FROM python:3.11-slim

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    librdkafka-dev \
    gcc \
    && rm -rf /var/lib/apt/lists/*

# Install dependencies
RUN pip install --no-cache-dir \
    confluent-kafka==2.3.0 \
    avro-python3==1.10.2 \
    requests==2.31.0

COPY init.py .
COPY state_service.py .
