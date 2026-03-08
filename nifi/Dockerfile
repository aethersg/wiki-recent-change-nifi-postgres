ARG NIFI_VERSION=2.8.0
FROM apache/nifi:${NIFI_VERSION}

ARG POSTGRES_JDBC_VERSION=42.7.10

USER root

RUN curl -fsSL "https://jdbc.postgresql.org/download/postgresql-${POSTGRES_JDBC_VERSION}.jar" \
    -o /opt/nifi/nifi-current/lib/postgresql.jar && \
    chown nifi:nifi /opt/nifi/nifi-current/lib/postgresql.jar

USER nifi
