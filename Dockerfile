FROM python:3.12-slim

WORKDIR /app

# Install dependencies first (cached layer)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy source
COPY aggregator.py .

# Default: show help (user mounts CSV at runtime)
ENTRYPOINT ["python", "aggregator.py"]
CMD ["--help"]
