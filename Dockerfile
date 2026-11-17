FROM python:3.11-slim

# Install system utilities & build tools
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    curl \
    git \
    make \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace

# Install Python requirements
COPY requirements.txt .
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt

# Copy platform source tree
COPY . .

# Set Python path
ENV PYTHONPATH="/workspace"

CMD ["python", "-m", "unittest", "discover", "tests"]
