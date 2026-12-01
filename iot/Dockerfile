FROM python:3.11-slim-bookworm

ENV PYTHONUNBUFFERED=1 GX_ANALYTICS_ENABLED=False TQDM_DISABLE=1
WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY *.py *.sql *.yaml ./

USER 65532
EXPOSE 8080
CMD ["gunicorn", "--bind", "0.0.0.0:8080", "--workers", "1", "--timeout", "290", "service:app"]
