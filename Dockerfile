# StatsBomb ETL Pipeline Docker Container
FROM python:3.11-slim

# Set metadata
LABEL maintainer="StatsBomb ETL Team"
LABEL description="Enterprise ETL Pipeline for StatsBomb Football Data"
LABEL version="2.0"

# Set working directory
WORKDIR /app

# Set environment variables
ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1

# Install system dependencies
RUN apt-get update && apt-get install -y \
    git \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Copy requirements first for better Docker layer caching
COPY requirements.txt .

# Install Python dependencies
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY . .

# Create non-root user for security
RUN useradd --create-home --shell /bin/bash etl && \
    chown -R etl:etl /app
USER etl

# Create directories for data and logs
RUN mkdir -p /app/logs /app/temp

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=30s --retries=3 \
    CMD python test_connection.py || exit 1

# Default command
CMD ["python", "full_etl_pipeline.py", "open-data/data"]

# Documentation
EXPOSE 8080
VOLUME ["/app/logs", "/app/temp", "/app/open-data"]