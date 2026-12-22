#!/usr/bin/env bash
# bench/agentflow/scripts/pg.sh start|stop [dir] : a fresh PostgreSQL 16 on CPUs 0-2, tuned as a
# production primary for a write-heavy queue (fsync and synchronous_commit on: every commit
# durable before it is acknowledged, as Leader0's fsync-per-ack default).
set -e
CMD=$1 D=${2:-${WORK:-/tmp/agentflow}/pg} BIN=${PG_BIN:-/usr/lib/postgresql/16/bin}
case $CMD in
start)
  pkill -f "$BIN/postgres -D $D" 2>/dev/null || true; sleep 1; rm -rf $D; mkdir -p $D; chown postgres $D
  su postgres -c "$BIN/initdb -D $D -A trust -U postgres >/dev/null"
  cat >> $D/postgresql.conf <<CONF
listen_addresses = '127.0.0.1'
port = 5432
max_connections = 400
shared_buffers = 3GB
effective_cache_size = 8GB
work_mem = 16MB
maintenance_work_mem = 512MB
wal_level = ${PG_WAL_LEVEL:-replica}
wal_compression = lz4
default_toast_compression = lz4
wal_buffers = 64MB
max_wal_size = 16GB
min_wal_size = 2GB
checkpoint_timeout = 15min
checkpoint_completion_target = 0.9
synchronous_commit = ${PG_SYNC:-on}
fsync = on
full_page_writes = on
random_page_cost = 1.1
autovacuum_vacuum_scale_factor = 0.05
autovacuum_vacuum_cost_limit = 2000
log_min_messages = warning
CONF
  echo "host replication postgres 127.0.0.1/32 trust" >> $D/pg_hba.conf
  su postgres -c "taskset -c ${PG_CPUS:-0-2} $BIN/pg_ctl -D $D -l $D/log -w start >/dev/null"
  if [ -n "$PG_REPLICA" ]; then
    # a synchronous standby (RDS Multi-AZ, Patroni with synchronous_mode): a commit is
    # acknowledged once the standby has flushed it too, so every ack is on 2 disks, as Leader0's
    R=$D-standby; pkill -f "$BIN/postgres -D $R" 2>/dev/null || true; rm -rf $R; mkdir -p $R; chown postgres $R; chmod 700 $R
    su postgres -c "$BIN/pg_basebackup -h 127.0.0.1 -U postgres -D $R -R -X stream -c fast"
    sed -i "s/^port = 5432/port = 5433/" $R/postgresql.conf
    echo "primary_conninfo = 'host=127.0.0.1 port=5432 user=postgres application_name=standby1'" >> $R/postgresql.auto.conf
    su postgres -c "taskset -c ${PG_CPUS:-0-2} $BIN/pg_ctl -D $R -l $R/log -w start >/dev/null"
    psql -h 127.0.0.1 -U postgres -qc "ALTER SYSTEM SET synchronous_standby_names = 'standby1'" -c "SELECT pg_reload_conf()" >/dev/null
  fi
  psql -h 127.0.0.1 -U postgres -qc "CREATE DATABASE agentflow" ;;
stop) su postgres -c "$BIN/pg_ctl -D $D -m fast stop" >/dev/null 2>&1 || true
  su postgres -c "$BIN/pg_ctl -D $D-standby -m fast stop" >/dev/null 2>&1 || true ;;
esac
