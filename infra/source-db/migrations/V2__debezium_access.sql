-- Least-privilege user for Debezium: replication + read access only.
-- The password is a Flyway placeholder, set via FLYWAY_PLACEHOLDERS_DEBEZIUMPASSWORD.
CREATE ROLE debezium WITH LOGIN REPLICATION PASSWORD '${debeziumPassword}';
GRANT USAGE ON SCHEMA public TO debezium;
GRANT SELECT ON documents TO debezium;


-- Publication is created here, so Debezium does not need table ownership.
-- New tables to capture must be added with ALTER PUBLICATION in a later migration.
CREATE PUBLICATION documents_pub FOR TABLE documents;
