FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    HOST=0.0.0.0 \
    PORT=8080 \
    DATA_ROOT=/data

WORKDIR /app

# 零第三方依赖：仅拷贝应用代码
COPY app/ /app/app/

RUN mkdir -p /data/batches /data/tmp

EXPOSE 8080

# 简单健康检查（标准库 urllib，无需 curl/wget）
HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
  CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8080/api/health', timeout=3).status==200 else 1)"

CMD ["python", "-m", "app.server"]
