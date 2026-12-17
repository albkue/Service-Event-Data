FROM apache/spark:3.5.3-python3

USER root

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/opt/platform

WORKDIR /opt/platform

RUN pip install --no-cache-dir \
    psycopg[binary]==3.2.3 \
    pyarrow==17.0.0 \
    pydantic==2.9.2

# Pre-download Spark Kafka, S3A (Hadoop AWS), and PostgreSQL JDBC jars into Spark's jars dir
RUN curl -fsSL https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar -o /opt/spark/jars/spark-sql-kafka-0-10_2.12-3.5.3.jar \
    && curl -fsSL https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar -o /opt/spark/jars/spark-token-provider-kafka-0-10_2.12-3.5.3.jar \
    && curl -fsSL https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.5.1/kafka-clients-3.5.1.jar -o /opt/spark/jars/kafka-clients-3.5.1.jar \
    && curl -fsSL https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar -o /opt/spark/jars/commons-pool2-2.11.1.jar \
    && curl -fsSL https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar -o /opt/spark/jars/hadoop-aws-3.3.4.jar \
    && curl -fsSL https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar -o /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar \
    && curl -fsSL https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar -o /opt/spark/jars/postgresql-42.7.4.jar

COPY pipelines ./pipelines
COPY quality ./quality

USER spark
