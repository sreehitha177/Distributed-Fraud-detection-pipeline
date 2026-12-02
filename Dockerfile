# syntax=docker/dockerfile:1

FROM python:3.11-slim-bookworm

ARG SPARK_KAFKA_PACKAGE=org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.4
ARG MSK_IAM_AUTH_VERSION=2.3.7

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    SPARK_HOME=/opt/spark \
    SPARK_LOCAL_IP=127.0.0.1

WORKDIR /app

RUN apt-get update \
    && apt-get install --no-install-recommends -y openjdk-17-jre-headless tini \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt ./
RUN python -m pip install --no-cache-dir --upgrade pip \
    && python -m pip install --no-cache-dir -r requirements.txt \
    && ln -s "$(python -c 'from pathlib import Path; import pyspark; print(Path(pyspark.__file__).parent)')" "$SPARK_HOME"

# Resolve the Structured Streaming Kafka connector while building, rather than
# requiring access to Maven Central every time a consumer container starts.
COPY docker/resolve_spark_packages.py /tmp/resolve_spark_packages.py
RUN spark-submit --packages "$SPARK_KAFKA_PACKAGE" /tmp/resolve_spark_packages.py \
    && cp /root/.ivy2/jars/org.apache.spark_spark-sql-kafka-0-10_2.12-*.jar "$SPARK_HOME/jars/" \
    && cp /root/.ivy2/jars/org.apache.spark_spark-token-provider-kafka-0-10_2.12-*.jar "$SPARK_HOME/jars/" \
    && cp /root/.ivy2/jars/org.apache.kafka_kafka-clients-*.jar "$SPARK_HOME/jars/" \
    && cp /root/.ivy2/jars/org.apache.commons_commons-pool2-*.jar "$SPARK_HOME/jars/" \
    && rm -rf /root/.ivy2 /tmp/resolve_spark_packages.py

# Spark 3.4.4 uses Kafka client 3.3.2. Keep the IAM plugin below the release
# that raised its Kafka compile floor to 3.9.2, and use the self-contained JAR
# so its AWS SDK dependencies do not conflict with Spark's own dependencies.
ADD --chmod=0644 https://github.com/aws/aws-msk-iam-auth/releases/download/v${MSK_IAM_AUTH_VERSION}/aws-msk-iam-auth-${MSK_IAM_AUTH_VERSION}-all.jar \
    $SPARK_HOME/jars/aws-msk-iam-auth.jar
RUN python -c "import zipfile; archive = zipfile.ZipFile('$SPARK_HOME/jars/aws-msk-iam-auth.jar'); assert 'software/amazon/msk/auth/iam/IAMLoginModule.class' in archive.namelist()"

COPY ml_model/ ./ml_model/
COPY kafka_stream/ ./kafka_stream/
COPY tests/ ./tests/
COPY docker/entrypoint.sh /usr/local/bin/fraud-pipeline

RUN chmod 0755 /usr/local/bin/fraud-pipeline \
    && addgroup --gid 10001 app \
    && adduser --disabled-password --gecos "" --uid 10001 --ingroup app --home /home/app app \
    && mkdir -p /data /models /home/app \
    && chown -R app:app /app /data /models /home/app

USER app

VOLUME ["/data"]

ENTRYPOINT ["/usr/bin/tini", "--", "fraud-pipeline"]
CMD ["help"]
