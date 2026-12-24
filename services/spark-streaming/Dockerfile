FROM apache/spark:3.5.5-python3

USER root

WORKDIR /opt/app
COPY requirements.txt /opt/app/requirements.txt
RUN pip install --no-cache-dir -r /opt/app/requirements.txt

# Pre-fetch Spark Kafka connector JARs and copy into /opt/spark/jars at build time
# so runtime startup needs zero Maven downloads and zero Ivy write permissions.
ENV IVY_HOME=/opt/spark/ivy-cache
RUN mkdir -p /opt/spark/ivy-cache /tmp/spark-checkpoint \
    && echo 'print("Kafka connector JARs resolved")' > /tmp/noop.py \
    && /opt/spark/bin/spark-submit \
       --master local[1] \
       --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 \
       --conf spark.jars.ivy=/opt/spark/ivy-cache \
       /tmp/noop.py \
    && cp /opt/spark/ivy-cache/jars/*.jar /opt/spark/jars/ \
    && rm -f /tmp/noop.py \
    && chown -R spark:spark /opt/spark/ivy-cache /opt/app /tmp/spark-checkpoint

COPY streaming_job.py /opt/app/streaming_job.py
RUN chown spark:spark /opt/app/streaming_job.py

USER spark

ENTRYPOINT ["bash", "-c", "rm -rf /tmp/spark-checkpoint && mkdir -p /tmp/spark-checkpoint && /opt/spark/bin/spark-submit --master local[2] --driver-memory 1g /opt/app/streaming_job.py"]
