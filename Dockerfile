FROM apache/airflow:2.10.3-python3.10

USER root
# Java runtime + tooling for PySpark. curl is needed by the container healthchecks.
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless wget zip unzip curl \
    && rm -rf /var/lib/apt/lists/*

# The apache/airflow pip shim refuses to run as root, so dependencies are
# installed as the `airflow` user (into /home/airflow/.local).
USER airflow
RUN pip install --no-cache-dir --retries 5 --timeout 120 \
    pyspark==3.5.0 \
    psycopg2-binary \
    requests \
    python-dotenv \
    minio

# Iceberg / S3 / PostgreSQL runtime jars (versions pinned in lakehouse_io.py) are
# baked into the image and loaded through `spark.jars`, so a cold container never
# resolves Maven coordinates at run time.
USER airflow
RUN mkdir -p /opt/airflow/iceberg-jars && cd /opt/airflow/iceberg-jars     && curl -fsSL -O https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.8.1/iceberg-spark-runtime-3.5_2.12-1.8.1.jar     && curl -fsSL -O https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.8.1/iceberg-aws-bundle-1.8.1.jar     && curl -fsSL -O https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar     && curl -fsSL -O https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar     && curl -fsSL -O https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.3/postgresql-42.7.3.jar     && ls -l /opt/airflow/iceberg-jars
