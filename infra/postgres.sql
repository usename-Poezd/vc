-- Выделенная БД платформы. Пароли назначаются только при создании ролей.
\getenv api_password PG_API_PASSWORD
\getenv migrator_password PG_MIGRATOR_PASSWORD

SELECT format('CREATE ROLE api LOGIN PASSWORD %L', :'api_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'api')
\gexec
SELECT format('CREATE ROLE api_migrator LOGIN PASSWORD %L', :'migrator_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'api_migrator')
\gexec

REVOKE ALL ON DATABASE :"DBNAME" FROM PUBLIC;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT CONNECT ON DATABASE :"DBNAME" TO api, api_migrator;
GRANT USAGE ON SCHEMA public TO api, api_migrator;
-- CREATE на БД нужен для доверенных расширений, на схеме — для DDL.
GRANT CREATE ON DATABASE :"DBNAME" TO api_migrator;
GRANT CREATE ON SCHEMA public TO api_migrator;
