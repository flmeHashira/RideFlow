FROM python:3.11-slim

# Set the working directory
WORKDIR /app

# Install system dependencies (needed by some Python packages)
RUN apt-get update && apt-get install -y gcc libffi-dev && rm -rf /var/lib/apt/lists/*

# Copy requirements and install them
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy the rest of the application code
COPY . .

# Default command (can be overridden in docker-compose)
CMD ["python", "-m", "v2.producer"]