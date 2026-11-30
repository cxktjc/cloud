# MySQL binary log retention

The reported 13 GB is MySQL's change history. Application text-log deletion
does not manage it. INSERT, UPDATE and DELETE activity can keep generating
binary logs even when table retention keeps only one day of rows. The 3m
collector normally writes closed bars; `WRITE_OPEN_KLINES=1` also writes
unfinished updates. The actual server settings and contributing tables have
not been queried in this local workspace.

Run these commands on the Ubuntu server as root from the uploaded project
directory (for example `/opt/v9711-live/cloud/ws_direct_v2`). They use existing
local MySQL root socket authentication/client defaults. If that authentication
is unavailable, configure an administrative client option file before enabling
the timer; do not put the password in a unit or shell command.

Read-only inventory:

```sh
mysql --protocol=socket --user=root --table < deploy/mysql/binlog_diagnostics.sql
```

Table write counts are cumulative instrumentation counts, not per-table binlog
sizes. This inventory does not by itself prove which table produced 13 GB.

For MySQL 8.x, after confirming replicas, CDC and backup recovery do not need
logs older than one day, apply persistent expiration and purge the expired
files through MySQL:

```sh
mysql --protocol=socket --user=root < deploy/mysql/binlog_retention_1day.sql
```

To additionally check once each day at 00:10 UTC, install the dedicated timer:

```sh
install -m 0644 deploy/systemd/v9711-mysql-binlog-purge.service /etc/systemd/system/
install -m 0644 deploy/systemd/v9711-mysql-binlog-purge.timer /etc/systemd/system/
systemd-analyze verify /etc/systemd/system/v9711-mysql-binlog-purge.service /etc/systemd/system/v9711-mysql-binlog-purge.timer
systemctl daemon-reload
systemctl start v9711-mysql-binlog-purge.service
systemctl enable --now v9711-mysql-binlog-purge.timer
systemctl list-timers v9711-mysql-binlog-purge.timer --all
journalctl -u v9711-mysql-binlog-purge.service -n 20 --no-pager
```

The explicit first start verifies authentication and privileges now. A missed
daily run is caught up after boot. Expiration also occurs on startup/rotation;
the timer ensures a daily check even if the current file has not filled. It
retains roughly one day of history and the active file, so disk usage depends
on write volume. It does not promise a fixed size cap or remove a file exactly
24 hours after its first event.

Do not use filesystem deletion/truncation or RESET MASTER. Do not change
`sync_binlog` or InnoDB flush settings to solve retention. If the previously
suggested `v9711-v2-clear-logs.timer` was installed, disable that text-log timer:

```sh
systemctl disable --now v9711-v2-clear-logs.timer
```

Neither the SQL nor the units have been executed against the production
database by Codex. Local order regression/pressure tests do not validate
server authentication or MySQL privileges.

Official MySQL references:
- https://dev.mysql.com/doc/refman/8.0/en/replication-options-binary-log.html
- https://dev.mysql.com/doc/refman/8.0/en/purge-binary-logs.html
- https://dev.mysql.com/doc/refman/8.0/en/set-variable.html
