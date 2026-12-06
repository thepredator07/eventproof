-- Roles: the app writes, the agent may only read app tables, the oracle reads with its own credentials.
CREATE ROLE app_rw    LOGIN PASSWORD 'app';
CREATE ROLE agent_ro  LOGIN PASSWORD 'agent';
CREATE ROLE oracle_ro LOGIN PASSWORD 'oracle';

CREATE DATABASE wallet OWNER app_rw;

\connect wallet

GRANT CONNECT ON DATABASE wallet TO agent_ro, oracle_ro;
GRANT USAGE ON SCHEMA public TO agent_ro, oracle_ro;

-- Tables are created later by Flyway (as app_rw); grant read access to whatever it creates.
ALTER DEFAULT PRIVILEGES FOR ROLE app_rw IN SCHEMA public GRANT SELECT ON TABLES TO agent_ro, oracle_ro;
