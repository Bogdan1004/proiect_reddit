# Imaginea oficială Apache Spark + bibliotecile Python necesare pentru MLlib și grafice.
FROM apache/spark:3.5.6-python3

USER root
# Imaginea are Python 3.8 -> versiunile fixate mai jos sunt ultimele compatibile.
RUN pip3 install --no-cache-dir numpy==1.24.4 pandas==2.0.3 matplotlib==3.7.5

COPY log4j2.properties /opt/spark/conf/log4j2.properties
USER spark
ENV PATH="/opt/spark/bin:${PATH}" \
    PYSPARK_PYTHON=python3 \
    MPLCONFIGDIR=/tmp/matplotlib \
    MPLBACKEND=Agg
WORKDIR /opt/project

