FROM python:3.11-slim-bookworm

RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd -g 1099 spark \
    && useradd -m -u 1099 -g 1099 spark \
    && pip install --no-cache-dir pyspark==4.0.4 great-expectations==1.19.0 PyYAML==6.0.2 google-cloud-storage==2.19.0

ENV PYSPARK_PYTHON=/usr/local/bin/python3 SPARK_LOCAL_IP=127.0.0.1 PYTHONUNBUFFERED=1 \
    GX_ANALYTICS_ENABLED=False TQDM_DISABLE=1 \
    PYSPARK_SUBMIT_ARGS="--driver-memory 1536m pyspark-shell"

WORKDIR /app
COPY clean_history.py ./
USER spark
ENTRYPOINT ["python", "/app/clean_history.py"]
