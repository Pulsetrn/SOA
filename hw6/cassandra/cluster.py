import json
import subprocess
from pathlib import Path
from time import monotonic, sleep


def cql(statement):
    command = ["cqlsh", "127.0.0.1", "--no-color", "-e", statement.strip()]
    completed = subprocess.run(command, check=True, text=True, stdout=subprocess.PIPE)
    return [
        json.loads(line.strip())
        for line in completed.stdout.splitlines()
        if line.strip().startswith("{")
    ]


def wait_for_ring():
    deadline = monotonic() + 120
    while monotonic() < deadline:
        status = subprocess.check_output(["nodetool", "status"], text=True, timeout=15)
        if sum(line.startswith("UN ") for line in status.splitlines()) == 3:
            print(status, flush=True)
            return
        sleep(3)
    raise RuntimeError("Three Cassandra nodes did not become Up/Normal")


def main():
    wait_for_ring()
    previous = cql(
        "SELECT JSON replication FROM system_schema.keyspaces WHERE keyspace_name = 'warehouse';"
    )
    definition = Path("/init/001_keyspace.cql").read_text()
    if not previous:
        cql(definition)
    elif previous[0]["replication"].get("warehouse") != "3":
        cql(definition.replace("CREATE KEYSPACE IF NOT EXISTS", "ALTER KEYSPACE", 1))

    cql(
        "CREATE TABLE IF NOT EXISTS warehouse.cluster_migrations (name text PRIMARY KEY);"
    )
    marker = "name = 'warehouse_rf3'"
    if cql(
        f"CONSISTENCY ALL; SELECT JSON name FROM warehouse.cluster_migrations WHERE {marker};"
    ):
        return
    if previous:
        subprocess.run(
            ["nodetool", "repair", "-full", "-seq", "warehouse"],
            check=True,
            timeout=180,
        )
    cql(
        "CONSISTENCY ALL; INSERT INTO warehouse.cluster_migrations (name) VALUES ('warehouse_rf3');"
    )


if __name__ == "__main__":
    main()
