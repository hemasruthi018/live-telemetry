FROM node:20-slim

WORKDIR /app

# Install dependencies
COPY package.json .
RUN npm install --production

# Copy application
COPY index.js .

# Expose port
EXPOSE 8003

# Environment variables
ENV NODE_ENV=production
ENV OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector:4317
ENV DEPLOYMENT_ENVIRONMENT=demo

# Run application
CMD ["node", "index.js"]
