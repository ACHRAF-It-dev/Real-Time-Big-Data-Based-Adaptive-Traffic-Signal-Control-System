FROM python:3.11-slim

WORKDIR /app
ENV PROJECT_ROOT=/app

COPY services/decision-service/requirements.txt .
RUN pip install --no-cache-dir --timeout 120 --retries 10 -r requirements.txt

COPY config ./config
COPY services/decision-service/decision_engine.py .

CMD ["python", "-u", "decision_engine.py"]
