-- Keep the cluster administrator's credentials out of both application containers.
\getenv password DURQUE_DB_PASSWORD
CREATE ROLE durque LOGIN PASSWORD :'password';
ALTER DATABASE durque OWNER TO durque;
