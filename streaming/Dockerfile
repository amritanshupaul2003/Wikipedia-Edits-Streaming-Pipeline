FROM apache/spark:4.3.0-scala2.13-java17-python3-ubuntu
USER root
RUN pip install --no-cache-dir psycopg2-binary==2.9.* pytest==8.*

# Resolve the Kafka connector at build time so that startup needs no downloads.
RUN echo "" > /tmp/noop.py \
    && /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/ivy \
         --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0 /tmp/noop.py \
    && cp /tmp/ivy/jars/*kafka*.jar /tmp/ivy/jars/*commons-pool2*.jar /opt/spark/jars/ \
    && rm -rf /tmp/ivy /tmp/noop.py

RUN mkdir /checkpoints /lake && chown spark /checkpoints /lake
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip:/app
WORKDIR /app
COPY streaming streaming
USER spark
CMD ["/opt/spark/bin/spark-submit", "--driver-memory", "1g", "streaming/main.py"]
