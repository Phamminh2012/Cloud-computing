# Iceberg REST catalog backed by Postgres. The stock fixture only bundles SQLite, which fails with
# SQLITE_BUSY when Job C commits to several tables at once.
FROM apache/iceberg-rest-fixture:1.9.2
ADD --chmod=644 https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /usr/lib/iceberg-rest/postgresql.jar
CMD ["java", "-cp", "iceberg-rest-adapter.jar:postgresql.jar", "org.apache.iceberg.rest.RESTCatalogServer"]
