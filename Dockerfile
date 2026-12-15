
FROM python:3.11-slim

RUN apt-get update && \
    apt-get install -y openjdk-21-jre-headless && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

WORKDIR /app

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt
COPY scripts/ scripts/
COPY pyspark/ pyspark/
COPY data/raw/ data/raw/

CMD ["bash", "-c", "python scripts/raw_report.py && python pyspark/crime_etl.py"]

