# Spark 3.5 + conector de Kafka + librerías de Python que usan los jobs y el productor.
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root
# Conector Kafka para Structured Streaming (se baja una sola vez al construir la imagen)
ARG MVN=https://repo1.maven.org/maven2
ADD --chmod=644 ${MVN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar /opt/spark/jars/
ADD --chmod=644 ${MVN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar /opt/spark/jars/
ADD --chmod=644 ${MVN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD --chmod=644 ${MVN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/

# numpy: Spark MLlib | pandas: toPandas | kafka-python: productor de la parte A
RUN pip install --no-cache-dir "numpy<2" "pandas<2.3" "kafka-python>=2.0.3"

ENV PATH="/opt/spark/bin:/opt/spark/sbin:${PATH}" \
    PYTHONUNBUFFERED=1
WORKDIR /opt/proyecto
