-- The named user (`wallet`) only has rights on the `wallet` database by default. The first
-- Flyway migration creates the event tables' own database, wallet_eventlog, and writes tables into it,
-- so the user gets that database too. This script runs as root, before the container becomes
-- ready, so the migrations then run as `wallet`.
GRANT ALL PRIVILEGES ON wallet_eventlog.* TO 'wallet'@'%';
FLUSH PRIVILEGES;
