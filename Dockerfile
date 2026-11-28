FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    VERSIONS_DIR=/app/versions \
    INITIAL_VERSION=v1 \
    TCP_HOST=0.0.0.0 \
    TCP_PORT=9009

WORKDIR /app

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY app /app/app
COPY versions /app/versions

# 网关需要同时监听 API 端口与探头 TCP 端口
EXPOSE 8000 9009

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
