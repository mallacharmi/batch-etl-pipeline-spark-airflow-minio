FROM apache/airflow:2.8.1-python3.11

USER root

# spark-submit (bundled inside the pyspark wheel) needs an actual JVM to run —
# the base Airflow image has no JDK at all, which causes "JAVA_HOME is not
# set" failures even though pyspark itself installed fine.
RUN apt-get update && \
    apt-get install -y --no-install-recommends default-jdk-headless curl && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# Pre-download the Hadoop-AWS / AWS SDK jars needed for s3a:// access to MinIO.
# Baking these in at build time (instead of using SparkSubmitOperator's
# --packages, which re-resolves from Maven Central over the network on
# EVERY single task run) removes a recurring source of flaky-network
# failures and makes every DAG run fully deterministic and offline-capable
# after the image is built once.
RUN mkdir -p /opt/spark-jars && \
    curl -fSL --retry 10 --retry-delay 5 -o /opt/spark-jars/hadoop-aws-3.3.4.jar \
      https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
    curl -fSL --retry 10 --retry-delay 5 -o /opt/spark-jars/aws-java-sdk-bundle-1.12.262.jar \
      https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar && \
    chown -R airflow:root /opt/spark-jars

USER airflow

COPY requirements.txt /requirements.txt

RUN pip install --no-cache-dir --user \
    --default-timeout=180 \
    --retries 15 \
    pyspark==3.5.8

RUN pip install --no-cache-dir --user \
    --default-timeout=180 \
    --retries 15 \
    -r /requirements.txt
