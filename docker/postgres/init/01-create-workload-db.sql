-- workload-service owns its own database. control-plane-service and workload-service both run
-- Flyway with V1, V2... migrations; sharing one database makes them collide on flyway_schema_history.
-- (outbox-relay-service deliberately shares control-plane-service's "statecraft" database instead.)
CREATE DATABASE statecraft_workload OWNER statecraft;
