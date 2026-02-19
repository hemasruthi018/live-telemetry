FROM python:3.11-slim

WORKDIR /app

# Install dependencies
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application
COPY main.py .

# Expose port
EXPOSE 8002

# Environment variables
ENV PYTHONUNBUFFERED=1
ENV OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317
ENV DEPLOYMENT_ENVIRONMENT=demo
ENV NOTIFICATION_SERVICE_URL=http://notification-service:8003

# Run application
CMD ["python", "main.py"]
