-- MySQL 8.x. Apply with an administrative MySQL client, not a filesystem delete.
-- Use a one-day window only when replicas, CDC and incremental backups do not
-- need older binary logs. This script does not change database table contents.
SELECT VERSION();
SHOW GLOBAL VARIABLES LIKE 'binlog_expire_logs%';

-- binlog_expire_logs_auto_purge exists from MySQL 8.0.29. Older 8.0 servers
-- purge automatically when binlog_expire_logs_seconds is nonzero.
SET @v9711_auto_purge_sql = IF(EXISTS(
    SELECT 1 FROM performance_schema.global_variables
    WHERE VARIABLE_NAME = 'binlog_expire_logs_auto_purge'),
    'SET PERSIST binlog_expire_logs_auto_purge = ON', 'DO 0');
PREPARE v9711_auto_purge FROM @v9711_auto_purge_sql;
EXECUTE v9711_auto_purge;
DEALLOCATE PREPARE v9711_auto_purge;

-- A legacy nonzero expire_logs_days setting conflicts at runtime with the
-- seconds-based setting. The legacy variable is absent from newer servers.
SET @v9711_legacy_expire_sql = IF(EXISTS(
    SELECT 1 FROM performance_schema.global_variables
    WHERE VARIABLE_NAME = 'expire_logs_days'),
    'SET PERSIST expire_logs_days = 0', 'DO 0');
PREPARE v9711_legacy_expire FROM @v9711_legacy_expire_sql;
EXECUTE v9711_legacy_expire;
DEALLOCATE PREPARE v9711_legacy_expire;

SET PERSIST binlog_expire_logs_seconds = 86400;
FLUSH BINARY LOGS;
PURGE BINARY LOGS BEFORE (NOW() - INTERVAL 1 DAY);
SHOW BINARY LOGS;
