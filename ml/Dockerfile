FROM python:3.11-slim-bookworm

WORKDIR /app
RUN pip install --no-cache-dir google-cloud-storage==2.19.0
COPY price_predictor.py serving.py ./

USER 65532
EXPOSE 8080
CMD ["python", "serving.py"]
