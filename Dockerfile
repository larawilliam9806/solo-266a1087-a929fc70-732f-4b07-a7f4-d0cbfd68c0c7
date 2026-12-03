FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    CI_LOG_LEVEL=INFO

WORKDIR /app

# Install dependencies first for better layer caching.
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# Application code and the built-in build sample.
COPY app ./app
COPY samples ./samples
COPY examples ./examples

# Run as an unprivileged user; the service only signals its own job groups.
RUN useradd --create-home --uid 10001 ciuser \
    && chown -R ciuser:ciuser /app
USER ciuser

EXPOSE 8000

HEALTHCHECK --interval=2s --timeout=4s --start-period=6s --retries=15 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=3).status == 200 else 1)"

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
