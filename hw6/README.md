# Smart Warehouse

## Блок 1. Запуск и контракт события

WMS — команда, которая публикует приёмку `PRODUCT_RECEIVED`. Kafka хранит её в `warehouse-events`, consumer читает и сохраняет запись в `warehouse.received_events`. Эта таблица показывает, что сообщение прошло весь путь. Расчёт складских остатков и обработка заказов появятся в следующем блоке.

```mermaid
sequenceDiagram
    participant W as WMS
    participant R as Schema Registry
    participant K as Kafka
    participant C as Consumer
    participant D as Cassandra

    Note over R,D: При старте bootstrap применяет CQL, создаёт топик и регистрирует Avro V1
    W->>R: Найти ID схемы ProductReceived
    W->>K: Опубликовать Avro с ID схемы
    K-->>C: Событие, партиция и offset
    C->>R: Прочитать схему по ID, если её ещё нет в кэше
    C->>D: INSERT INTO warehouse.received_events
    D-->>C: Запись подтверждена
    C->>K: Подтвердить offset для warehouse-state-consumer
```

Для `ProductReceived` используется subject `warehouse-events-warehouse.ProductReceived` с режимом совместимости `BACKWARD`. Свой subject у каждого типа Avro-записи позволяет развивать их схемы независимо. В этом блоке топик имеет одну партицию, а Cassandra — одну ноду с коэффициентом репликации 1. `event_id` служит ключом строки, чтобы можно было найти конкретное событие одним запросом.

## Запуск и проверка

Все команды выполняются из `hw6/`. Для первого запуска Docker скачивает образы и собирает приложение.

```sh
docker compose up -d --wait
docker compose logs bootstrap

event_id=$(uuidgen | tr '[:upper:]' '[:lower:]')
docker compose run --rm wms receive SKU-001 ZONE-A 100 --event-id "$event_id"
docker compose logs --tail=20 consumer
docker compose exec -T cassandra-1 cqlsh -e \
  "SELECT event_type, payload, kafka_partition, kafka_offset FROM warehouse.received_events WHERE event_id = $event_id;"
```

Подождите появления строки `Processed` с этим `event_id`. Запрос должен показать `PRODUCT_RECEIVED` и JSON с `SKU-001`, `ZONE-A` и количеством `100`. Номер партиции и offset должны совпасть с выводом WMS и consumer. Запрос к Kafka ниже показывает подтверждённую позицию `CURRENT-OFFSET`. При одном отправленном событии она на единицу больше offset самого сообщения.

```sh
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:29092 --group warehouse-state-consumer --describe
```

Schema Registry можно проверить из его контейнера. В новом стеке ответ содержит версию `1` для `ProductReceived`.

```sh
docker compose exec -T schema-registry curl -fsS \
  http://localhost:8081/subjects/warehouse-events-warehouse.ProductReceived/versions
```

Попробуйте остановить consumer, отправить новую приёмку с новым `event_id`, затем запустить consumer снова. Пока consumer остановлен, строка в Cassandra отсутствует. После запуска она появляется, а подтверждённый offset продвигается. Команда `docker compose down` останавливает стенд и сохраняет данные в именованных томах.
