FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY pact/ ./pact/

RUN mkdir -p /data /app/.pact

EXPOSE 8780

HEALTHCHECK --interval=15s --timeout=3s --start-period=5s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8780/api/health', timeout=2)"

STOPSIGNAL SIGTERM

CMD ["python", "-m", "pact.server.app", "--host", "0.0.0.0", "--port", "8780", "--db", "/data/runtime.sqlite"]
