FROM python:3.9-slim

WORKDIR /app

# Install dependencies
RUN pip install --no-cache-dir flask requests

# Copy application code
COPY src/ /app/src/

# Create data directory for logs
RUN mkdir -p /data

# Expose port
EXPOSE 5000

# Default command (will be overridden by docker-compose)
CMD ["python", "src/server.py"]
