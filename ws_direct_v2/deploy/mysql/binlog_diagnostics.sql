-- Read-only MySQL 8.x inventory. No row values or credentials are selected.
SELECT VERSION() AS version, @@hostname AS server, NOW() AS server_now;
SHOW GLOBAL VARIABLES WHERE Variable_name IN (
    'log_bin', 'log_bin_basename', 'binlog_format', 'binlog_row_image',
    'max_binlog_size', 'binlog_expire_logs_seconds',
    'binlog_expire_logs_auto_purge', 'expire_logs_days');
SHOW BINARY LOGS;
-- Counts are cumulative since instrumentation/server reset, not binlog bytes.
SELECT OBJECT_SCHEMA, OBJECT_NAME, COUNT_INSERT, COUNT_UPDATE, COUNT_DELETE,
       COUNT_WRITE
FROM performance_schema.table_io_waits_summary_by_table
WHERE OBJECT_SCHEMA NOT IN ('mysql', 'sys', 'performance_schema', 'information_schema')
ORDER BY COUNT_WRITE DESC
LIMIT 20;
