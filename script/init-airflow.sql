-- PostgreSQL 14 psql reads the deployment password from its environment.
\set app_password `printenv AIRFLOW_DB_PASSWORD`
CREATE ROLE airflow LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'app_password';
REVOKE ALL ON DATABASE airflow FROM PUBLIC;
ALTER DATABASE airflow OWNER TO airflow;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT USAGE, CREATE ON SCHEMA public TO airflow;
