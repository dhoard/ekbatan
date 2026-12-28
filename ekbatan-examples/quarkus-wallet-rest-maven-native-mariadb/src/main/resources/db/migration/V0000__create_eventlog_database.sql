-- In MariaDB, "schema" and "database" are synonyms, so the event tables get a database of
-- their own beside the app's. It is named after this service, wallet_eventlog, and the config names the
-- same one (ekbatan.sharding.eventlogSchema): every service on one server needs its own.
-- Created from the main DB connection, which works because mariadb_init.sql grants the connecting
-- user this database (in the compose / Testcontainers setup; the codegen container connects
-- as root).
CREATE DATABASE IF NOT EXISTS wallet_eventlog;
