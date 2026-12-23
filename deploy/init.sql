-- Flyway may create objects in its two schemas, not databases or other schemas.
BEGIN;
CREATE ROLE durque LOGIN;
REVOKE ALL ON DATABASE durque, postgres, template1 FROM PUBLIC;
GRANT CONNECT ON DATABASE durque TO durque;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA durque;
CREATE SCHEMA order_demo;
GRANT USAGE, CREATE ON SCHEMA durque, order_demo TO durque;

-- Do not echo the expanded password statement, even on an initialization error.
SET LOCAL log_statement = 'none';
SET LOCAL log_min_error_statement = 'panic';
\getenv password DURQUE_DB_PASSWORD
ALTER ROLE durque PASSWORD :'password';
\unset password
COMMIT;
