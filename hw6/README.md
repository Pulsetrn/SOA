# Smart Warehouse

WMS публикует складские события в Kafka, а consumer поддерживает в Cassandra остатки и статусы заказов. При старте `bootstrap` применяет CQL-миграции, создаёт топики `warehouse-events` и `warehouse-events-dlq`, регистрирует схемы Avro для восьми типов событий. У каждого типа свой subject с режимом совместимости `BACKWARD`. У `warehouse-events-warehouse.ProductReceived` зарегистрированы V1 и V2.

```mermaid
sequenceDiagram
    participant W as WMS CLI
    participant K as Kafka
    participant C as Consumer
    participant D as Cassandra

    W->>K: Опубликовать Avro-событие
    K-->>C: Событие, партиция и offset
    alt Некорректное событие
        C->>K: Опубликовать исходное событие и причину в DLQ
        K-->>C: Подтвердить запись в DLQ
    else Валидное событие
        C->>D: Найти event_id и проверить состояние обработки
        opt Для нового события
            C->>D: Проверить время события по SKU и заказу
            C->>D: Сохранить план с новыми значениями или пропуском
        end
        opt Для незавершённого плана
            C->>D: Выполнить план одним logged batch и отметить его выполненным
        end
    end
    C->>K: Подтвердить offset
```

По ID из сообщения consumer получает схему записи из Schema Registry. После перезапуска Cassandra сохраняет и состояние склада, и отметки об обработанных событиях. Если запись batch уже началась, повтор выполняет сохранённый план с теми же значениями. Если batch уже подтверждён и план завершён, повтор пропускает изменения. Kafka offset подтверждается после этих операций. При обновлении с версии, которая только архивировала события, `bootstrap` однократно применяет валидные архивные события в порядке Kafka offset. Для невалидной операции в архиве `bootstrap` пишет предупреждение и сохраняет исходную запись.

## Запросы к Cassandra

| Таблица | Первичный ключ | Запрос |
|---|---|---|
| `inventory_by_product_zone` | `((product_id, zone_id))` | Остаток одного товара в одной зоне |
| `inventory_by_product` | `(product_id, zone_id)` | Остатки товара по зонам и суммарные `total_available`, `total_reserved` |
| `inventory_by_zone` | `(zone_id, product_id)` | Все товары в зоне |
| `orders_by_id` | `(order_id)` | Статус заказа и зоны, в которых зарезервированы его позиции |
| `received_events`, `event_applications` | `(event_id)` | История конкретного события и решение о повторной доставке |
| `event_watermarks` | `((entity_type, entity_id))` | Время последней применённой операции для товара или заказа |

В первых трёх таблицах partition key соответствует фильтру запроса. В таблицах по товару и по зоне clustering key отличает строки внутри партиции. В `inventory_by_product` итог хранится в статических колонках и виден во всех строках товара. Запросы обходятся без JOIN и `ALLOW FILTERING`.

Топик `warehouse-events` использует одну партицию, которая задаёт общий порядок записи, в том числе для заказов с несколькими SKU. Значения записываются с CQL timestamp, возрастающим вместе с Kafka offset. Повтор старой попытки с тем же offset не перезаписывает более новые остатки. Топик и складскую БД нужно сохранять или сбрасывать вместе.

Прямой резерв и резерв по заказу учитываются отдельно внутри общего `reserved_quantity`. Команда `release` снимает прямой резерв, а завершение заказа списывает его собственный резерв. Заказ с указанной зоной резервируется в ней. Позиции без зоны распределяются по доступным зонам в порядке их идентификаторов. Для инвентаризации пересчёт задаёт доступный остаток и сохраняет резерв.

## Запуск и проверка

Все команды выполняются из `hw6/`. При первом запуске Docker скачивает образы и собирает приложение, а три ноды Cassandra последовательно присоединяются к кластеру. Дождитесь завершения `docker compose up -d --build --wait` перед отправкой событий.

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

## Опоздавшие события и DLQ

Consumer сравнивает время события с последним принятым временем для затронутого SKU и, для заказа, его `order_id`. Время должно быть строго новее по каждой затронутой сущности. Если хотя бы одна отметка совпадает или новее события, consumer пишет `Stale` и подтверждает offset после сохранения истории события. Остатки, заказ и отметки времени при таком пропуске сохраняют прежние значения. Отметки хранятся по SKU целиком, поэтому это правило действует и для операций в разных зонах одного товара. Операция с несколькими SKU либо обновляет их все, либо пропускается целиком. При обновлении стенда отметки времени инициализируются из уже применённых событий.

Для нового события один logged batch обновляет затронутые строки трёх представлений, заказ при необходимости, отметки времени и историю. Cassandra гарантирует, что изменения logged batch в итоге применятся все или ни одно. Изоляция при чтении действует внутри одной партиции, поэтому параллельный читатель разных партиций во время записи может кратковременно увидеть разные версии строк. Для проверки согласованности запросы ниже выполняются после строки `Processed`.

```sh
docker compose run --rm wms receive SKU-LATE ZONE-A 100 --timestamp 2026-04-01T12:00:00Z
docker compose run --rm wms ship SKU-LATE ZONE-A 20 --timestamp 2026-04-01T12:05:00Z
docker compose run --rm wms receive SKU-LATE ZONE-A 50 --timestamp 2026-04-01T12:02:00Z
docker compose logs --tail=20 consumer
docker compose exec -T cassandra-1 cqlsh -e "
SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-LATE' AND zone_id='ZONE-A';
SELECT * FROM warehouse.inventory_by_product WHERE product_id='SKU-LATE';
SELECT * FROM warehouse.inventory_by_zone WHERE zone_id='ZONE-A' AND product_id='SKU-LATE';"
```

После трёх событий во всех представлениях остаётся `80`. Для проверки DLQ отправьте отрицательное количество, затем корректную отгрузку.

```sh
docker compose run --rm wms ship SKU-LATE ZONE-A -5 --timestamp 2026-04-01T12:06:00Z
docker compose run --rm wms ship SKU-LATE ZONE-A 10 --timestamp 2026-04-01T12:07:00Z
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --topic warehouse-events-dlq --from-beginning --timeout-ms 5000
```

В DLQ видны исходное событие, код `VALIDATION_ERROR`, причина, время ошибки и исходные Kafka topic, partition, offset. Поле `original_value_base64` сохраняет исходные байты, включая случаи, когда Avro декодировать не удалось. Валидная отгрузка после ошибки уменьшает остаток до `70`. Для повтора сценария используйте новый SKU.

Offset проблемного сообщения подтверждается после подтверждения публикации в DLQ. Если consumer успел опубликовать ошибку и прервался перед commit, DLQ может получить повтор с тем же ключом `topic:partition:offset`. При временной недоступности Cassandra, Kafka или Schema Registry consumer оставляет offset неподтверждённым. Обработка переподключается с сохранённой позиции, HTTP-сервер метрик продолжает работать.

## Кластер Cassandra

Три ноды работают в дата-центре `warehouse`. Для keyspace `warehouse` используется `NetworkTopologyStrategy` с `RF=3`. При переходе с одной ноды `cassandra-init` дожидается статуса `UN` у всех трёх нод, меняет коэффициент репликации, восстанавливает реплики через `nodetool repair -full` и отмечает завершение. Consumer стартует после этого. На новом стенде keyspace сразу создаётся с RF=3.

Чтение и запись используют `QUORUM`, то есть ожидают ответа двух из трёх реплик. Кворумы пересекаются хотя бы на одной реплике, поэтому чтение видит последнюю успешно подтверждённую запись в модели с одним писателем. `ONE` обычно отвечает быстрее и работает с одной доступной репликой, но может прочитать устаревшие данные. `ALL` ждёт все три и теряет доступность после остановки любой ноды.

```sh
docker exec cassandra-1 nodetool status
docker compose run --rm wms receive SKU-NODE ZONE-A 200
# Дождитесь Processed в логах consumer перед остановкой ноды.
docker stop cassandra-2
docker compose run --rm --no-deps wms ship SKU-NODE ZONE-A 50
# После Processed ожидается 150. При остановленной ноде ONE и QUORUM отвечают, ALL — нет.
for level in ONE QUORUM ALL; do
  docker exec cassandra-1 cqlsh -e "CONSISTENCY $level; SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-NODE' AND zone_id='ZONE-A';"
done
docker start cassandra-2
docker exec cassandra-1 nodetool status
```

Для запуска WMS при остановленной ноде используется `--no-deps`, чтобы Compose не запустил её вместе с командой. После возврата ноды дождитесь трёх `UN`. Для повторного прогона используйте новый SKU.

## Мониторинг и алерт

- `http://localhost:8016/health` возвращает `200`, когда consumer получил партицию Kafka, брокер доступен и Cassandra отвечает на чтение с `QUORUM`. Если проверка связи не проходит, endpoint возвращает `503`.
- `http://localhost:8016/metrics` отдаёт `consumer_lag` по партициям, `events_processed_total` по `event_type`, гистограмму `event_processing_duration_seconds` и `cassandra_write_errors_total`. Счётчик событий считает только операции, изменившие состояние. Гистограмма включает попытки обработки, включая повторы и DLQ.
- `http://localhost:3000/d/smart-warehouse/smart-warehouse` открывает дашборд Grafana с lag, скоростью обработки и ошибками записи. `http://localhost:9090/alerts` показывает состояние алерта Prometheus.

Lag — разница между концом партиции и подтверждённым offset группы. Если у группы ещё нет offset, отсчёт начинается с первого доступного сообщения. Отдельный `lag-exporter` запрашивает эти позиции у Kafka и продолжает отдавать метрику при остановленном consumer. Дашборд и алерт используют именно этот источник lag.

```sh
curl -fsS http://localhost:8016/health
curl -fsS http://localhost:8016/metrics
docker compose stop consumer
for i in 1 2 3 4 5 6 7; do
  docker compose run --rm --no-deps wms receive "SKU-LAG-$i" ZONE-A 1
done
# На странице Prometheus /alerts WarehouseConsumerLagHigh переходит в Firing
# после того, как lag выше 5 сохраняется 15 секунд.
docker compose start consumer
```

После запуска consumer lag падает до нуля, а алерт гаснет. Prometheus собирает метрики каждые пять секунд.

## Эволюция схемы приёмки

Обе версии `warehouse.ProductReceived` приходят в `warehouse-events`. Схема V2 добавляет `supplier_id` типа `["null", "string"]` с `default: null`. В режиме `BACKWARD` новая схема может прочитать данные, записанные предыдущей схемой. Старому событию, в котором поля ещё нет, соответствует значение `null`.

Kafka-сообщение содержит ID схемы записи. Consumer декодирует по этому ID и различает V1 и V2 по наличию поля в декодированном событии. Обе версии пополняют остаток одинаково. Значение `supplier_id` сохраняется в `warehouse.received_events` по `event_id` приёмки, поэтому поставки одного SKU можно посмотреть отдельно.

```sh
sku=SKU-SCHEMA-$(uuidgen | cut -c1-8)
v1=$(uuidgen | tr '[:upper:]' '[:lower:]')
v2=$(uuidgen | tr '[:upper:]' '[:lower:]')
docker compose run --rm --no-deps wms receive "$sku" ZONE-A 10 \
  --schema-version 1 --event-id "$v1" --timestamp 2026-04-01T12:00:00Z
docker compose run --rm --no-deps wms receive "$sku" ZONE-A 20 \
  --schema-version 2 --supplier-id SUP-001 --event-id "$v2" --timestamp 2026-04-01T12:01:00Z

docker compose exec -T schema-registry curl -fsS \
  http://localhost:8081/subjects/warehouse-events-warehouse.ProductReceived/versions

# После двух строк Processed в логах consumer ожидаются null, SUP-001 и остаток 30.
docker exec cassandra-1 cqlsh -e "
CONSISTENCY QUORUM;
SELECT event_id, supplier_id FROM warehouse.received_events WHERE event_id = $v1;
SELECT event_id, supplier_id FROM warehouse.received_events WHERE event_id = $v2;
SELECT total_available FROM warehouse.inventory_by_product WHERE product_id = '$sku';"
```

Для приёмки WMS по умолчанию использует V1. С `--schema-version 2` и без `--supplier-id` WMS отправляет V2 со значением `null`.

### Добавление следующей версии

1. Создайте `schemas/<тип>-vN.avsc`. Сохраните имя и namespace записи, чтобы subject остался прежним. Новому необязательному полю задайте значение по умолчанию. Существующие файлы версий оставьте в проекте.
2. При необходимости добавьте CQL-миграцию и обновите consumer, чтобы он сохранял новое поле и обрабатывал старые события, где поля ещё нет.
3. Пересоберите и поднимите стенд командой `docker compose up -d --build --wait`. `bootstrap` сверяет новую схему с предыдущей через Registry перед регистрацией и проверяет номер зарегистрированной версии.
4. Опубликуйте события обеих версий в одном топике и проверьте историю приёмок, остаток и список версий в Schema Registry.
