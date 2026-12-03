# Smart Warehouse

## Запуск

```powershell
docker compose up --build
```

WMS принимает события на `POST http://localhost:8080/events`. Если `event_id` и `timestamp` пропущены, WMS заполнит их сам. `timestamp` передаётся в миллисекундах Unix, `schema_version` по умолчанию равна 1.

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:8080/events -ContentType application/json -Body '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-009","zone_id":"ZONE-A","quantity":10}'
```

## Cassandra и обработка событий

| Таблица | Ключи и запрос |
| --- | --- |
| `inventory_by_product_zone` | Partition key `product_id`, clustering key `zone_id`. Можно прочитать одну зону товара или все его зоны. |
| `inventory_by_product` | Partition key `product_id`. В одной строке общий доступный и зарезервированный остаток. |
| `inventory_by_zone` | Partition key `zone_id`, clustering key `product_id`. Все товары зоны лежат в одной партиции. |
| `orders` | Partition key `order_id`. Статус и позиции заказа читаются одной строкой. |
| `processed_events` | Partition key `event_id`. По нему проверяется дубликат и читаются версия, поставщик и результат обработки. |

У `warehouse-events` одна партиция, чтобы обновления товара и заказы с несколькими SKU обрабатывались последовательно. Группа `warehouse-state-consumer` подтверждает offset после записи состояния либо после подтверждения публикации в DLQ. В логе есть `event_id`, `event_type`, offset, partition и результат. При ошибке подключения consumer повторяет текущее сообщение с того же offset.

Перед записью consumer проверяет `event_id` и сохраняет рассчитанные значения в `processed_events`. Один logged batch записывает остатки во все три таблицы и обновляет заказ, если он есть. После подтверждения batch событие получает статус `APPLIED`. При повторной доставке незавершённого события consumer берёт сохранённые значения и повторяет batch, поэтому количество не прибавляется повторно. Logged batch гарантирует доставку всех мутаций, но при чтении во время записи между разными партициями возможен промежуточный результат.

Временная метка последнего события хранится для SKU и заказа. Событие с более ранней или равной меткой пропускается. Для заказа проверяются все затронутые SKU.

Keyspace использует `NetworkTopologyStrategy` с RF=3 в дата-центре `warehouse`. Чтения и записи идут с `QUORUM`. При трёх репликах достаточно двух ответов и кворумы пересекаются. `ONE` ждёт один ответ и может вернуть старое значение, поэтому для расчёта новых остатков используется `QUORUM`.

## Проверка

Сценарии рассчитаны на исходные SKU без остатков. Команда отправляет сообщения в Kafka, результат их обработки можно увидеть в `docker compose logs -f consumer`. Запросы выполняются через `docker exec -it cassandra-1 cqlsh` после `USE warehouse;`.

### 1. Базовый цикл

```powershell
docker compose exec -T producer python demo.py basic
```

Можно прогнать шаги отдельно, добавляя к команде номера от 1 до 6. После приёмки в A доступно 100. После резерва доступно 70, зарезервировано 30. Перемещение оставляет 50 в A и 20 в B. Отгрузка уменьшает доступный остаток в A до 40. Создание заказа меняет остаток в A на 25 доступных и 45 зарезервированных. После завершения заказа остаётся 25 доступных и 30 зарезервированных.

```sql
SELECT * FROM inventory_by_product_zone WHERE product_id = 'SKU-001';
SELECT * FROM inventory_by_product WHERE product_id = 'SKU-001';
SELECT * FROM orders WHERE order_id = 'ORDER-001';
```

### 2. Идемпотентность

```powershell
docker compose exec -T producer python demo.py duplicate
```

Оба сообщения имеют одинаковый `event_id`. В логе будут `applied` и `duplicate`. Для `SKU-002` в зоне A и в общем остатке доступно 50.

### 3. Согласованность таблиц

```powershell
docker compose exec -T producer python demo.py consistency
```

Во всех трёх таблицах есть 100 доступных единиц `SKU-003`.

```sql
SELECT * FROM inventory_by_product_zone WHERE product_id = 'SKU-003' AND zone_id = 'ZONE-A';
SELECT * FROM inventory_by_product WHERE product_id = 'SKU-003';
SELECT * FROM inventory_by_zone WHERE zone_id = 'ZONE-A' AND product_id = 'SKU-003';
```

### 4. События вне порядка

```powershell
docker compose exec -T producer python demo.py late
```

У `SKU-004` останется 80 единиц. Третье событие получит статус `stale` в логе.

### 5. DLQ

```powershell
docker compose exec -T producer python demo.py dlq
docker compose exec -T kafka kafka-console-consumer --bootstrap-server kafka:29092 --topic warehouse-events-dlq --from-beginning --max-messages 1
```

В DLQ попадёт отгрузка с количеством `-5`, причиной ошибки и Kafka-метаданными. Следующая приёмка даст 20 единиц `SKU-005`.

### 6. Отказ одной ноды

```powershell
docker exec cassandra-1 nodetool status
docker compose exec -T producer python demo.py cluster 1
```

Дождитесь записи 200 единиц `SKU-006`, затем остановите вторую ноду и отправьте отгрузку.

```powershell
docker stop cassandra-2
docker exec cassandra-1 nodetool status
docker compose exec -T producer python demo.py cluster 2
```

После отгрузки останется 150. Проверьте чтение в сессии `cqlsh`. С `ONE` и `QUORUM` запрос проходит, с `ALL` для чтения нужны три узла.

```sql
CONSISTENCY ONE
SELECT * FROM inventory_by_product WHERE product_id = 'SKU-006';
CONSISTENCY QUORUM
SELECT * FROM inventory_by_product WHERE product_id = 'SKU-006';
CONSISTENCY ALL
SELECT * FROM inventory_by_product WHERE product_id = 'SKU-006';
```

```powershell
docker start cassandra-2
docker exec cassandra-1 nodetool status
```

После присоединения в `nodetool status` снова три узла `UN`.

### 7. Мониторинг

Откройте [health](http://localhost:8082/health), [metrics](http://localhost:8082/metrics) и [дашборд Grafana](http://localhost:3000/d/smart-warehouse). В Grafana используется вход `admin` / `admin`. На дашборде есть lag по партициям, скорость обработки и ошибки записи.

```powershell
docker compose exec -T producer python demo.py monitor
docker compose stop consumer
docker compose exec -T producer python demo.py monitor
```

Первая команда отправляет десять событий разных типов. После остановки consumer отдельный exporter продолжает измерять разницу между последним и подтверждённым offset. Когда lag больше 5 в течение 15 секунд, на странице [Prometheus Alerts](http://localhost:9090/alerts) сработает `WarehouseConsumerLag`.

```powershell
docker compose start consumer
```

Lag вернётся к нулю после обработки накопившихся событий.

### 8. Эволюция схем

```powershell
docker compose exec -T producer python demo.py evolution
Invoke-RestMethod http://localhost:8081/subjects/warehouse-events-value/versions
```

Команда печатает два `event_id`. Подставьте каждый в запрос. Для V1 поле `supplier_id` будет `null`, для V2 — `SUP-001`. В остатках товара `SKU-008` будет 40 единиц.

```sql
SELECT schema_version, supplier_id, status FROM processed_events WHERE event_id = '<event_id>';
```

Для subject `warehouse-events-value` используется `BACKWARD`. Новая схема должна позволять прочитать события предыдущей версии. Consumer берёт схему записи по ID из Kafka-сообщения и явно обрабатывает V1 и V2. Колонка для поставщика добавляется второй миграцией.

1. Скопируйте текущий файл Avro в следующий `schemas/warehouse-event-vN.avsc`, сохранив имя записи.
2. Добавьте поле со значением по умолчанию. Для необязательных полей используется `["null", "string"]` с `"default": null`.
3. Добавьте CQL-миграцию для новой колонки и обработку поля в consumer.
4. Пересоберите контейнеры через `docker compose up --build`. Producer автоматически зарегистрирует новую схему с проверкой совместимости.
5. Отправьте события с предыдущей и новой `schema_version` в один топик и проверьте обе записи в Cassandra.
