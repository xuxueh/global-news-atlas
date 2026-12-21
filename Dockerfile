FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    GLOBAL_NEWS_HOST=0.0.0.0 \
    GLOBAL_NEWS_PORT=8000 \
    GLOBAL_NEWS_SOURCES_FILE=/data/sources.json

WORKDIR /app
COPY server.py index.html ./
RUN useradd --system --uid 10001 --home-dir /nonexistent app \
    && mkdir -p /data \
    && chown 10001:10001 /data

USER 10001:10001
EXPOSE 8000
CMD ["python", "server.py"]
