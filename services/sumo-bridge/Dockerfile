FROM python:3.11-slim

# System libraries that the SUMO program needs to start
RUN apt-get update \
    && apt-get install -y --no-install-recommends libgl1 libx11-6 libxext6 libxrender1 libexpat1 libatomic1 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
ENV PROJECT_ROOT=/app

COPY services/sumo-bridge/requirements.txt .
# New pip can resume a broken download
RUN pip install --no-cache-dir --timeout 60 --retries 10 pip==25.3
RUN --mount=type=cache,target=/root/.cache/pip \
    pip install --timeout 60 --retries 10 \
    --resume-retries 100 -r requirements.txt

COPY config ./config
COPY sumo ./sumo
COPY services/sumo-bridge/bridge.py .

CMD ["python", "-u", "bridge.py"]
