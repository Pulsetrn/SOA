#!/bin/bash
set -eu

broker_list=kafka:29092,kafka-2:29092,kafka-3:29092
topics=/opt/kafka/bin/kafka-topics.sh
reassign=/opt/kafka/bin/kafka-reassign-partitions.sh
configs=/opt/kafka/bin/kafka-configs.sh

available_topics=$("$topics" --bootstrap-server "$broker_list" --list)
for topic in movie-events _schemas __consumer_offsets; do
    if ! grep -Fxq "$topic" <<< "$available_topics"; then
        # On a new cluster Kafka creates the offsets topic when the first group joins.
        continue
    fi

    description=$("$topics" --bootstrap-server "$broker_list" --describe --topic "$topic")
    if ! grep -q 'ReplicationFactor: 3' <<< "$description"; then
        # Existing single-broker stacks retain their logs. Add the missing replicas in place.
        assignment=$(mktemp)
        awk -v topic="$topic" '
            BEGIN { printf "{\"version\":1,\"partitions\":[" }
            {
                for (i = 1; i <= NF; i++) {
                    if ($i == "Partition:") {
                        p = $(i + 1)
                        printf "%s{\"topic\":\"%s\",\"partition\":%d,\"replicas\":[%d,%d,%d]}",
                            separator, topic, p, 1 + p % 3, 1 + (p + 1) % 3, 1 + (p + 2) % 3
                        separator = ","
                    }
                }
            }
            END { print "]}" }
        ' <<< "$description" > "$assignment"
        "$reassign" --bootstrap-server "$broker_list" --reassignment-json-file "$assignment" --execute
        rm -f "$assignment"
    fi

    for attempt in $(seq 1 30); do
        description=$("$topics" --bootstrap-server "$broker_list" --describe --topic "$topic")
        if awk '
            { for (i = 1; i <= NF; i++) if ($i == "Isr:") { n++; if (split($(i + 1), ids, ",") < 3) lagging++ } }
            END { exit !(n && !lagging) }
        ' <<< "$description"; then
            break
        fi
        if [ "$attempt" -eq 30 ]; then
            echo "Timed out waiting for three in-sync replicas of $topic" >&2
            exit 1
        fi
        sleep 1
    done

    if [ "$topic" != __consumer_offsets ]; then
        "$configs" --bootstrap-server "$broker_list" --entity-type topics --entity-name "$topic" \
            --alter --add-config min.insync.replicas=2
    fi
done
