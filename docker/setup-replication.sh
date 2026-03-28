#!/usr/bin/env bash
# Creates logical subscriptions on the subscriber once both databases are up.
# Publication name matches subscription name for each stream.
set -euo pipefail

export PGPASSWORD="${POSTGRES_PASSWORD:-postgres}"

wait_ready() {
  local host="$1"
  until pg_isready -h "$host" -U postgres -d replication_demo -q; do
    sleep 0.5
  done
}

wait_ready primary
wait_ready subscriber

create_sub_if_missing() {
  local name="$1"

  local exists
  exists=$(psql -h subscriber -U postgres -d replication_demo -tAc \
    "SELECT count(*) FROM pg_subscription WHERE subname = '${name}'")

  if [[ "$exists" != "0" ]]; then
    echo "Subscription ${name} already exists; skipping."
    return 0
  fi

  psql -h subscriber -U postgres -d replication_demo -v ON_ERROR_STOP=1 <<SQL
CREATE SUBSCRIPTION ${name}
CONNECTION 'host=primary port=5432 user=postgres password=postgres dbname=replication_demo'
PUBLICATION ${name}
WITH (copy_data = true);
SQL
  echo "Logical replication subscription ${name} (publication ${name}) created."
}

create_sub_if_missing sub_a
create_sub_if_missing sub_b

echo "Replication setup finished."
