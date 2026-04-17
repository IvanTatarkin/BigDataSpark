FROM apache/spark:3.5.1-scala2.12-java17-python3-ubuntu

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/spark/custom-jars /opt/spark/work-dir \
    && curl -fsSL "https://jdbc.postgresql.org/download/postgresql-42.7.3.jar" \
        -o /opt/spark/custom-jars/postgresql-42.7.3.jar \
    && curl -fsSL "https://repo1.maven.org/maven2/com/clickhouse/clickhouse-jdbc/0.6.3/clickhouse-jdbc-0.6.3-all.jar" \
        -o /opt/spark/custom-jars/clickhouse-jdbc-0.6.3-all.jar \
    && chown -R spark:spark /opt/spark/custom-jars /opt/spark/work-dir

USER spark

WORKDIR /opt/spark/work-dir
