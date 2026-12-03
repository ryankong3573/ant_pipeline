FROM python:3.12-slim

# Spark needs Java
RUN apt-get update && apt-get install -y --no-install-recommends default-jre-headless \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
RUN pip install --no-cache-dir pyspark==4.3.0
COPY spark_job.py .
CMD ["python3", "-u", "spark_job.py"]