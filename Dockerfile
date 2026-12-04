FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Install dependencies first for better layer caching.
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY app /app/app
COPY examples /app/examples
COPY scripts /app/scripts
COPY tests /app/tests

# Run as a non-root user.
RUN groupadd --system gsb && useradd --system --gid gsb --home-dir /app gsb \
    && chown -R gsb:gsb /app
USER gsb

EXPOSE 8080 8081

# Default command starts the cache API (the compose file overrides this for
# the origin / demo / selftest services).
CMD ["python", "-m", "app.cache_api", "--host", "0.0.0.0", "--port", "8080", "--origin", "http://origin:8081"]
