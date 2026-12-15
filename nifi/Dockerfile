# NiFi plus the PostgreSQL JDBC driver, used by the "PostgreSQL ingestion" flow.
# The MongoDB processors already ship with the official image.
FROM apache/nifi:2.6.0
ADD --chown=nifi:nifi \
    https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar \
    /opt/nifi/drivers/postgresql.jar
