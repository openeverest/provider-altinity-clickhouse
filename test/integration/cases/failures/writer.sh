#!/bin/sh
# Runs in the writer pod: inserts ascending ids through the client Service,
# like an application, and logs "ok <id> <epoch>" or "fail <id> <epoch>". A
# failed insert is retried with the same id: ClickHouse drops the repeated
# block when the first attempt was written after all.
id=0
while true; do
  if clickhouse-client --host "clickhouse-$NAME" --port 9440 --secure --accept-invalid-certificate \
      --user admin --password "$PW" --connect_timeout 2 --receive_timeout 5 --send_timeout 5 \
      -q "INSERT INTO default.failures VALUES ($id)" >/dev/null 2>&1; then
    echo "ok $id $(date +%s)"
    id=$((id + 1))
  else
    echo "fail $id $(date +%s)"
  fi
  sleep 0.5
done
