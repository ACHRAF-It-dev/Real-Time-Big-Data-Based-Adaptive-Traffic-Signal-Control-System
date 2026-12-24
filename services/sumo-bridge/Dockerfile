FROM python:3.11-slim

# System libraries that the SUMO program needs to start
RUN apt-get update \
    && apt-get install -y --no-install-recommends libgl1 libx11-6 libxext6 libxrender1 libexpat1 libatomic1 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
ENV PROJECT_ROOT=/app

COPY services/sumo-bridge/requirements.txt .
RUN pip install --no-cache-dir --timeout 120 --retries 10 -r requirements.txt

COPY config ./config
COPY sumo ./sumo
COPY services/sumo-bridge/bridge.py .

CMD ["python", "-u", "bridge.py"]
