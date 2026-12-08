FROM python:3.11-slim

ENV DEBIAN_FRONTEND=noninteractive
ENV PYTHONUNBUFFERED=1

RUN apt-get update && apt-get install -y --no-install-recommends \
    batctl \
    iproute2 \
    iputils-ping \
    net-tools \
    procps \
    curl \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir \
    fastapi \
    uvicorn \
    psutil \
    icmplib \
    pydantic

WORKDIR /app
COPY agent/ /app/agent/
COPY baseline/ /app/baseline/
COPY scripts/ /app/scripts/
RUN chmod +x /app/scripts/*.sh

CMD ["sleep", "infinity"]
