# Spark 3.5.3 + Python 3 resmi imaji
FROM apache/spark:3.5.3-python3

USER root

# Kafka baglantisi icin gereken jar'lar imaj build edilirken indirilir,
# boylece calisma aninda internetten paket cekilmez.
ARG MAVEN=https://repo1.maven.org/maven2
ADD ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar /opt/spark/jars/
ADD ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar /opt/spark/jars/
ADD ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/
RUN chmod 644 /opt/spark/jars/*.jar

# Test ureticisi (test_producer.py) icin Kafka istemcisi
RUN pip install --no-cache-dir kafka-python==2.0.2

# Spark loglarini sadelestir (sadece WARN ve ustu)
RUN mkdir -p /opt/spark/conf && printf '%s\n' \
    'rootLogger.level = warn' \
    'rootLogger.appenderRef.stdout.ref = console' \
    'appender.console.type = Console' \
    'appender.console.name = console' \
    'appender.console.target = SYSTEM_ERR' \
    'appender.console.layout.type = PatternLayout' \
    'appender.console.layout.pattern = %d{HH:mm:ss} %p %c{1}: %m%n' \
    > /opt/spark/conf/log4j2.properties

WORKDIR /app
COPY streaming_job.py test_producer.py /app/
RUN mkdir -p /tmp/checkpoints && chown -R spark:spark /tmp/checkpoints

USER spark

CMD ["/bin/sh", "-c", "/opt/spark/bin/spark-submit --master local[${SPARK_CORES:-2}] --driver-memory ${SPARK_DRIVER_MEMORY:-512m} --conf spark.sql.shuffle.partitions=${SPARK_CORES:-2} --conf spark.ui.showConsoleProgress=false /app/streaming_job.py"]
