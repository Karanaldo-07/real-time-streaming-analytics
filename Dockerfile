FROM python:3.12-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt pyspark==3.5.6
COPY *.py *.sql *.html *.json pytest.ini ./
RUN useradd -m runner
USER runner
ENV SPARK_LOCAL_IP=127.0.0.1
CMD ["python","broker.py","watch"]
