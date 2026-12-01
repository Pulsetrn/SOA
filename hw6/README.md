# Smart Warehouse

WMS публикует складские события в Kafka, а consumer поддерживает в Cassandra остатки и статусы заказов. При старте `bootstrap` применяет CQL-миграции, создаёт топик `warehouse-events` и регистрирует восемь схем Avro V1. Каждая схема имеет свой subject вида `warehouse-events-warehouse.ProductReceived` с режимом совместимости `BACKWARD`.

```mermaid
sequenceDiagram
    participant W as WMS CLI
    participant K as Kafka
    participant C as Consumer
    participant D as Cassandra

    W->>K: Опубликовать Avro-событие
    K-->>C: Событие, партиция и offset
    C->>D: Найти event_id и проверить состояние обработки
    alt Событие было обработано
        C->>K: Подтвердить offset
    else Событие новое или его запись нужно завершить
        opt Для нового события
            C->>D: Прочитать товар по зонам и заказ, если нужен
            C->>D: Сохранить план с новыми абсолютными значениями
        end
        C->>D: Записать остатки, заказ и историю одним logged batch
        C->>D: Пометить план как выполненный
        C->>K: Подтвердить offset
    end
```

По ID из сообщения consumer получает схему записи из Schema Registry. После перезапуска Cassandra сохраняет и состояние склада, и отметки об обработанных событиях. Если запись batch уже началась, повтор выполняет сохранённый план с теми же значениями. Если batch уже подтверждён и план завершён, повтор пропускает изменения. Kafka offset подтверждается после этих операций. При обновлении стенда с первого блока `bootstrap` один раз применяет валидные архивные события в порядке Kafka offset. Для невалидной операции в архиве `bootstrap` пишет предупреждение и сохраняет исходную запись.

## Запросы к Cassandra

| Таблица | Первичный ключ | Запрос |
|---|---|---|
| `inventory_by_product_zone` | `((product_id, zone_id))` | Остаток одного товара в одной зоне |
| `inventory_by_product` | `(product_id, zone_id)` | Остатки товара по зонам и суммарные `total_available`, `total_reserved` |
| `inventory_by_zone` | `(zone_id, product_id)` | Все товары в зоне |
| `orders_by_id` | `(order_id)` | Статус заказа и зоны, в которых зарезервированы его позиции |
| `received_events`, `event_applications` | `(event_id)` | История конкретного события и решение о повторной доставке |

В первых трёх таблицах partition key соответствует фильтру запроса. В таблицах по товару и по зоне clustering key отличает строки внутри партиции. В `inventory_by_product` итог хранится в статических колонках и виден во всех строках товара. Запросы обходятся без JOIN и `ALLOW FILTERING`.

В учебном стенде одна партиция Kafka задаёт общий порядок записи, в том числе для заказов с несколькими SKU. Значения записываются с CQL timestamp, возрастающим вместе с Kafka offset. Повтор старой попытки с тем же offset не перезаписывает более новые остатки. Топик и складскую БД нужно сохранять или сбрасывать вместе. Cassandra пока работает на одной ноде с RF=1, чтения и записи выполняются с `QUORUM`. Logged batch обеспечивает eventual atomicity между партициями, изоляция при чтении действует внутри одной партиции.

Прямой резерв и резерв по заказу учитываются отдельно внутри общего `reserved_quantity`. Команда `release` снимает прямой резерв, а завершение заказа списывает его собственный резерв. Заказ с указанной зоной резервируется в ней. Позиции без зоны распределяются по доступным зонам в порядке их идентификаторов. Для инвентаризации пересчёт задаёт доступный остаток и сохраняет резерв.

## Запуск и проверка

Все команды выполняются из `hw6/`. Для первого запуска Docker скачивает образы и собирает приложение.

```sh
docker compose up -d --build --wait
docker compose run --rm wms --help
```

Сценарий удобно повторять с новыми идентификаторами товара и заказа. После команды дождитесь строки `Processed` в логах consumer с идентификатором из вывода WMS.

```sh
docker compose run --rm wms receive SKU-001 ZONE-A 100
docker compose run --rm wms reserve SKU-001 ZONE-A 30
docker compose run --rm wms move SKU-001 ZONE-A ZONE-B 20
docker compose run --rm wms ship SKU-001 ZONE-A 10
docker compose run --rm wms order-create ORDER-001 SKU-001:15
docker compose run --rm wms order-complete ORDER-001
docker compose logs --tail=20 consumer
```

После завершения заказа в A доступны 25 единиц и 30 в прямом резерве. В B доступны 20 единиц. Итого доступны 45, заказ имеет статус `COMPLETED`.

```sh
docker compose exec -T cassandra-1 cqlsh -e "
SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-A';
SELECT * FROM warehouse.inventory_by_product WHERE product_id='SKU-001';
SELECT * FROM warehouse.inventory_by_zone WHERE zone_id='ZONE-B';
SELECT * FROM warehouse.orders_by_id WHERE order_id='ORDER-001';"
```

Для проверки повторной доставки отправьте приёмку дважды с одинаковыми ID и временем. Остаток вырастет на 50 единиц один раз, в логах появится `Duplicate`.

```sh
event_id=$(uuidgen | tr '[:upper:]' '[:lower:]')
for attempt in 1 2; do
  docker compose run --rm wms receive SKU-002 ZONE-A 50 \
    --event-id "$event_id" --timestamp 2026-04-01T12:00:00Z
done

docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:29092 --group warehouse-state-consumer --describe
```

Остановите consumer, отправьте новую приёмку и снова запустите consumer. До запуска запись отсутствует, а после запуска появляется. `CURRENT-OFFSET` в выводе Kafka указывает на следующее сообщение группы. `docker compose down` останавливает стенд и сохраняет данные в именованных томах.
