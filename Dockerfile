FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY pyproject.toml README.md LICENSE NOTICE ./
COPY orchestrator ./orchestrator
COPY bench ./bench
RUN pip install --no-cache-dir ".[otel,mcp,postgres,cards]" \
 && useradd --create-home --uid 10001 mao \
 && mkdir -p /app/data && chown mao /app/data
USER mao
EXPOSE 8200
HEALTHCHECK --interval=10s --timeout=3s --retries=5 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8200/healthz')"
ENTRYPOINT ["mao"]
CMD ["--config", "/app/config/config.yaml", "serve", "--host", "0.0.0.0", "--port", "8200"]
