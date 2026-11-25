#!/bin/sh
set -eu

client() {
    clickhouse-client --host clickhouse --user analytics --password cinema-local "$@"
}

old_queue=$(client --query "SELECT count() FROM system.tables WHERE database = 'default' AND name = 'movie_events_queue' AND NOT position(create_table_query, 'kafka-2:29092')")
if [ "$old_queue" -gt 0 ]; then
    # Preserve the raw table and Kafka group while replacing the old broker list.
    client --multiquery --query 'DROP TABLE IF EXISTS movie_events_ingest; DROP TABLE IF EXISTS movie_events_queue;'
fi
client --queries-file /migrations/001_ingestion.sql /migrations/002_aggregates.sql
