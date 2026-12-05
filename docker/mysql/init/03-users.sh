#!/bin/bash
# Creates the lab's MySQL users from the .env values passed in by docker-compose.
# A shell script (not .sql) because plain SQL init files can't read environment variables.
# DEMO-ONLY credentials.
set -euo pipefail

mysql -uroot -p"$MYSQL_ROOT_PASSWORD" <<SQL
-- Debezium: least privilege for snapshot + binlog streaming.
--   SELECT on shop.*          read rows during the snapshot (only the captured DB)
--   RELOAD                    FLUSH TABLES (consistent snapshot locking)
--   SHOW DATABASES            discover databases
--   REPLICATION SLAVE         read the binlog, like a replica
--   REPLICATION CLIENT        SHOW BINARY LOG STATUS / GTID position
CREATE USER IF NOT EXISTS '${MYSQL_DEBEZIUM_USER}'@'%' IDENTIFIED BY '${MYSQL_DEBEZIUM_PASSWORD}';
GRANT SELECT ON shop.* TO '${MYSQL_DEBEZIUM_USER}'@'%';
GRANT RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '${MYSQL_DEBEZIUM_USER}'@'%';

-- App user: writes source changes into shop (the scripts) and owns the sink read model.
CREATE USER IF NOT EXISTS '${MYSQL_APP_USER}'@'%' IDENTIFIED BY '${MYSQL_APP_PASSWORD}';
GRANT SELECT, INSERT, UPDATE, DELETE ON shop.* TO '${MYSQL_APP_USER}'@'%';
GRANT ALL PRIVILEGES ON sink.* TO '${MYSQL_APP_USER}'@'%';
FLUSH PRIVILEGES;
SQL
echo "03-users.sh: created ${MYSQL_DEBEZIUM_USER} and ${MYSQL_APP_USER}"
