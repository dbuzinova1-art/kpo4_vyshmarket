# ВышМаркет — асинхронная система заказов и оплат (ДЗ №4 по КПО)

Учебный микросервисный маркетплейс с асинхронной оплатой заказов через RabbitMQ, двумя отдельными базами PostgreSQL, защитой от двойного списания (`effectively exactly-once` поверх доставки `at-least-once`) и конкурентным изменением баланса через `Compare-And-Swap`.

Остатки на складе, корзина и аутентификация по условию ТЗ не моделируются — основной фокус сделан на жизненном цикле заказа (`NEW` -> `FINISHED` / `CANCELLED`), работе со счётом и поведении системы при дублях сообщений, параллельных запросах и временных сбоях сервисов.

---

## 1. Быстрый запуск

Для запуска нужен Docker с поддержкой Docker Compose. Из корня репозитория выполните:

```bash
docker compose up
```

При первом запуске Docker сам соберёт образы трёх сервисов и поднимет PostgreSQL и RabbitMQ. Таблицы БД (`OrdersSchemaInitializer`, `PaymentsSchemaInitializer`) и очереди брокера (`RabbitMqTopology`) создаются автоматически при старте.

Полезные команды:

```bash
docker compose up -d --build   # пересобрать образы и запустить в фоне
docker compose ps              # проверить статус всех 6 контейнеров
docker compose down            # остановить контейнеры, сохранив тома
docker compose down -v         # остановить и полностью очистить БД и очереди
```

### Адреса сервисов

Внутренние сервисы (`orders-service`, `payments-service`) и обе базы PostgreSQL доступны только внутри сети `vyshmarket-net`; наружу на `127.0.0.1` опубликованы только API Gateway (`:8080`) и RabbitMQ Management UI (`:15672`):

| Сервис | Адрес |
| --- | --- |
| API Gateway | `http://localhost:8080` |
| Swagger API Gateway | `http://localhost:8080/swagger` |
| Health Gateway (readiness) | `http://localhost:8080/health` |
| Liveness Gateway | `http://localhost:8080/health/live` |
| RabbitMQ Management UI | `http://localhost:15672` |

Вход в RabbitMQ Management UI (учётные данные заданы явно в `docker-compose.yml`, так как стандартный `guest` работает только с `localhost` и блокирует подключения между контейнерами):
- логин: `vyshmarket`
- пароль: `vyshmarket_pass`

Для стабильного хранения данных в томе `rabbitmq_data` при пересоздании контейнера у брокера зафиксированы `hostname: rabbitmq` и `RABBITMQ_NODENAME: rabbit@rabbitmq`.

### Локальная сборка и юнит-тесты (без Docker)

В `Directory.Build.props` указан `net8.0` с `<RollForward>Major</RollForward>`, поэтому проект собирается на .NET 8, .NET 9 и .NET 10 SDK:

```bash
dotnet build -c Release
dotnet test -c Release --no-build
```

---

## 2. Архитектура и разделение ответственности

Система состоит из трёх сервисов (отдельные процессы и Docker-контейнеры), общей библиотеки контрактов, двух баз PostgreSQL и брокера RabbitMQ:

```text
src/
  VyshMarket.Shared            DTO запросов/ответов, MoneyLimits под NUMERIC(18,2), контракты событий, QueueNames и ServiceErrorResponse (0 NuGet-пакетов)
  VyshMarket.ApiGateway        единая точка входа (порт 8080), чистый routing через DownstreamProxy, Swagger и /health
  VyshMarket.OrdersService     микросервис заказов (внутренний порт 8081): orders_db, Transactional Outbox и приём результатов оплаты
  VyshMarket.PaymentsService   микросервис оплат (внутренний порт 8082): payments_db, счета, CAS, Transactional Inbox и Outbox
tests/
  VyshMarket.Tests             44 xUnit-теста на потокобезопасных in-memory двойниках (без Docker)
postman/
  VyshMarket.postman_collection.json   коллекция из 32 запросов для Postman
```

Схема взаимодействия сервисов:

```text
                        ┌───────────────────────────────┐
  Клиент (Swagger /     │      VyshMarket.ApiGateway    │
  Postman) ────────────►│          (порт 8080)          │
                        └───────┬───────────────┬───────┘
                                │ HTTP          │ HTTP
                                ▼               ▼
                       ┌────────────────┐  ┌──────────────────┐
                       │ Orders Service │  │ Payments Service │
                       │     (8081)     │  │      (8082)      │
                       └───┬────────┬───┘  └───┬──────────┬───┘
                           │        ▲          ▲          │
                           ▼        │          │          ▼
                      [orders_db]   ▼          ▼    [payments_db]
                             ┌────────────────────────┐
                             │    RabbitMQ (:5672)    │
                             │ orders.payment-req     │
                             │ payments.result (+DLQ) │
                             └────────────────────────┘
```

- **API Gateway** — единственная внешняя HTTP-точка входа. Принимает клиентские запросы, проксирует их в нужный сервис через `DownstreamProxy` (с сохранением статуса, тела и заголовков `Location` / `Retry-After`) и при недоступности сервиса отдаёт структурированный `503 Service Unavailable`. В БД и RabbitMQ он не ходит.
- **Orders Service** отвечает за создание заказов, выдачу списка/статуса заказов, публикацию задач на оплату через Outbox и обновление статуса заказа по результату оплаты.
- **Payments Service** отвечает за открытие счёта (не более одного на `user_id`), пополнение через CAS, просмотр баланса/истории и асинхронное списание за заказы.
- У каждого бизнес-сервиса своя база PostgreSQL и свой Docker-том — прямого доступа одного сервиса к чужой БД нет.

### Схема таблиц в PostgreSQL

**База `orders_db` (`OrdersSchemaInitializer`):**
- `orders` — `id (PK)`, `user_id`, `amount NUMERIC(18,2) CHECK (amount > 0)`, `description`, `status CHECK ('NEW', 'FINISHED', 'CANCELLED')`, `failure_reason`, `created_at_utc`, `updated_at_utc`; индекс `(user_id, created_at_utc DESC)`.
- `outbox_messages` — `id (PK)`, `routing_key`, `payload`, `created_at_utc`, `published_at_utc`, `locked_until_utc`, `attempts`, `last_error`; частичный индекс `WHERE published_at_utc IS NULL`.

**База `payments_db` (`PaymentsSchemaInitializer`):**
- `accounts` — `user_id (PK)`, `balance NUMERIC(18,2) CHECK (balance >= 0)`, `version BIGINT`, `created_at_utc`, `updated_at_utc`. Первичный ключ `user_id` гарантирует не более одного счёта на пользователя.
- `account_transactions` — журнал операций (`TOP_UP` / `DEBIT`, `amount`, `balance_after`, `order_id`). Частичный уникальный индекс `ux_account_transactions_order_id ON (order_id) WHERE order_id IS NOT NULL` не даёт дважды списать один заказ.
- `payment_operations` — `order_id (PK)`, `user_id`, `amount`, `succeeded`, `failure_reason`. Фиксирует итог обработки заказа (как успешный, так и отказ).
- `inbox_messages` — `message_id (PK)`, `order_id`, `payload`, `status CHECK ('PENDING', 'PROCESSED')`, `received_at_utc`, `processed_at_utc`, `locked_until_utc`, `attempts`, `last_error`.
- `outbox_messages` — таблица исходящих событий `PaymentResultMessage`.

---

## 3. Основной сценарий работы

Сквозной путь от создания заказа до его финального статуса выглядит так:

```text
Клиент ──POST /api/orders──► API Gateway ──► Orders Service (orders_db: Order NEW + Outbox)
                                                    │
                                          [orders.payment-requested]
                                                    ▼
                                             Payments Service (payments_db: Inbox -> CAS -> Outbox)
                                                    │
                                             [payments.result]
                                                    ▼
                                             Orders Service (NEW -> FINISHED / CANCELLED)
```

По шагам:

1. **Создание заказа (`OrdersService`).** Клиент отправляет `POST /api/orders` через API Gateway. Сервис проверяет входные поля и сумму (`MoneyLimits`), в **одной SQL-транзакции** сохраняет заказ со статусом `NEW` и кладёт задачу на оплату в `outbox_messages`, после чего сразу возвращает `202 Accepted` с заголовком `Location` — клиент не ждёт окончания оплаты.
2. **Отправка задачи в очередь (`OrdersService`).** Фоновый `OrderOutboxPublisherWorker` забирает неотправленные записи из `outbox_messages`, публикует их в RabbitMQ (`orders.payment-requested`) с флагом `mandatory: true` и ждёт подтверждения брокера (`WaitForConfirmsOrDie`). Только после этого запись помечается как отправленная.
3. **Приём задачи (`PaymentsService`).** `OrderPaymentConsumerWorker` вычитывает сообщение из очереди, проверяет его формат (битые сообщения сразу уходят в `*.dlq`) и записывает в `inbox_messages` через `INSERT ... ON CONFLICT (message_id) DO NOTHING`. Подтверждение `BasicAck` отправляется брокеру только после записи в PostgreSQL.
4. **Списание и запись результата (`PaymentsService`).** Фоновый `PaymentInboxProcessorWorker` берёт запись из `inbox_messages` и в **одной SQL-транзакции** проверяет `payment_operations` по `order_id`, пытается списать деньги через CAS по полю `version` (либо фиксирует отказ `ACCOUNT_NOT_FOUND` / `INSUFFICIENT_FUNDS`), записывает итог в `payment_operations` и `outbox_messages` и переводит Inbox-запись в `PROCESSED`.
5. **Отправка результата оплаты (`PaymentsService`).** `PaymentOutboxPublisherWorker` публикует событие из `outbox_messages` в очередь `payments.result` с подтверждением брокера и помечает запись отправленной.
6. **Обновление статуса заказа (`OrdersService`).** `PaymentResultConsumerWorker` получает результат из `payments.result`, валидирует его и обновляет заказ в `orders_db` условным запросом (`WHERE id = @orderId AND user_id = @userId AND status = 'NEW'`) — статус меняется на `FINISHED` или `CANCELLED`. Клиент видит итоговый статус через `GET /api/orders/{id}?userId=...`.

---

## 4. API

Все маршруты доступны через API Gateway (`http://localhost:8080`) и описаны в Swagger UI:

| Метод и маршрут | Сервис | Коды ответа и назначение |
| --- | --- | --- |
| `POST /api/payments/accounts` | Payments | Открыть счёт (`{ "userId": "..." }`) — `201 + Location`, `400`, `409`, `503` |
| `POST /api/payments/accounts/{userId}/top-up` | Payments | Пополнить счёт (`{ "amount": 300.00 }`) через CAS — `200`, `400`, `404`, `503` (`ACCOUNT_BUSY` + `Retry-After`) |
| `GET /api/payments/accounts/{userId}/balance` | Payments | Текущий баланс и `version` счёта — `200`, `400`, `404`, `503` |
| `GET /api/payments/accounts/{userId}/transactions` | Payments | Журнал операций (`TOP_UP` и `DEBIT`) — `200`, `400`, `404`, `503` |
| `POST /api/orders` | Orders | Создать заказ (`{ "userId", "amount", "description" }`) — `202 + Location` (`NEW`), `400`, `503` |
| `GET /api/orders?userId={userId}` | Orders | Список заказов пользователя (`userId` обязателен) — `200`, `400`, `503` |
| `GET /api/orders/{orderId}?userId={userId}` | Orders | Статус конкретного заказа (`userId` обязателен) — `200`, `400`, `404`, `503` |
| `GET /health`, `GET /health/live` | Gateway | Readiness (проверка сервисов и их БД) и Liveness — `200` / `503` |

---

## 5. Обеспечение надёжности и согласованности

### Transactional Outbox
При создании заказа `OrdersService` в одной локальной транзакции PostgreSQL сохраняет сам заказ (`NEW`) и сообщение `OrderPaymentRequestedMessage` в `outbox_messages`. Если транзакция откатывается, не сохраняется ни то, ни другое. Если фиксируется — задача на оплату уже лежит в БД даже при временно недоступном RabbitMQ.

Фоновый воркер (`OrderOutboxPublisherWorker`) публикует записи с `Persistent = true`, `mandatory: true`, обработчиком `BasicReturn` (защита от немаршрутизируемых сообщений) и `WaitForConfirmsOrDie(5s)`, и помечает запись отправленной только после подтверждения брокера. При ошибке соединение сбрасывается (`ResetConnection`), а задача остаётся в Outbox и повторяется с экспоненциальной задержкой до 30 с. Тот же механизм работает в `PaymentOutboxPublisherWorker`.

### Transactional Inbox
`OrderPaymentConsumerWorker` проверяет формат входящей команды (`TryParseValidCommand`; некорректные сообщения сразу уходят в `orders.payment-requested.dlq`) и записывает её в `inbox_messages` с `ON CONFLICT (message_id) DO NOTHING`. `BasicAck` отправляется брокеру только после сохранения в БД или обнаружения дубликата. После этого ответственность за обработку переходит от брокера к `payments_db`, а `PaymentInboxProcessorWorker` проводит списание, фиксацию в `payment_operations`, запись в Outbox и перевод Inbox в `PROCESSED` в одной транзакции.

### Идемпотентность и effectively exactly-once
RabbitMQ работает с семантикой доставки **`at-least-once`** — при потере подтверждения или рестарте процесса одно сообщение может прийти повторно. Система не рассчитывает на `exactly-once` от брокера, а обеспечивает **`effectively exactly-once`** на уровне списания за счёт нескольких барьеров:
1. `inbox_messages.message_id` (`PRIMARY KEY` + `ON CONFLICT DO NOTHING`) — отбрасывает дубль того же сообщения.
2. `payment_operations.order_id` (`PRIMARY KEY`) — не даёт повторно обработать заказ даже при новом `message_id`.
3. Частичный уникальный индекс `ux_account_transactions_order_id` по `order_id` — запрещает две записи `DEBIT` на один заказ.
4. Одна SQL-транзакция для списания, `payment_operations`, Outbox и статуса `PROCESSED`.
5. Условный `UPDATE` заказа в `OrdersService` строго из статуса `NEW` и с проверкой `user_id` (точный дубль подтверждается `BasicAck`, а противоречащий результат или чужой `user_id` уходит в `payments.result.dlq`).

Результат отказа тоже сохраняется в `payment_operations`, поэтому повторная доставка события уже отклонённого заказа не спишет деньги внезапно, даже если пользователь позже пополнит счёт.

### Конкурентное изменение баланса (CAS)
Для защиты баланса от потерянных обновлений используется Compare-And-Swap (`IsolationLevel.ReadCommitted` + поле `version`). Сначала читаются `(balance, version)`, затем выполняется условное обновление:

```sql
UPDATE accounts
SET balance = @newBalance,
    version = @newVersion,
    updated_at_utc = @now
WHERE user_id = @userId
  AND version = @expectedVersion
  AND balance >= @amount;
```

Если параллельный запрос успел изменить счёт, `UPDATE` возвращает `0` строк, транзакция откатывается и `CasRetryHelper` (до 25 попыток с коротким случайным джиттером) перечитывает актуальное состояние. Ограничение `CHECK (balance >= 0)` в БД запрещает отрицательный баланс, а `MoneyLimits` не допускает переполнения `NUMERIC(18, 2)`. Если все 25 попыток исчерпаны при синхронном пополнении, `CasRetryLimitExceededException` отдаёт HTTP `503` (`ACCOUNT_BUSY` + `Retry-After: 1`); при фоновой оплате из Inbox заказ не отменяется, а задача повторяется с backoff.

### Захват фоновых задач (`FOR UPDATE SKIP LOCKED` + аренда)
Задачи из Outbox и Inbox выбираются короткой транзакцией с `FOR UPDATE SKIP LOCKED` и временной арендой `locked_until_utc = NOW() + 30s`, чтобы сетевая отправка в RabbitMQ шла вне транзакции БД. В Outbox-воркерах размер пачки ограничен `5` сообщениями (при таймауте подтверждения `5s` на сообщение это укладывается в `25s < 30s`). Если процесс всё же зависнет дольше срока аренды, запись может быть взята повторно — итоговую корректность в этом случае гарантируют механизмы идемпотентности.

### Поведение при сбоях

| Сбой | Поведение системы | Механизм |
| --- | --- | --- |
| Ошибка записи заказа | Заказ и Outbox-сообщение не сохраняются | Локальная SQL-транзакция |
| RabbitMQ недоступен | Заказ сохраняется (`202 NEW`), задача ждёт в Outbox | Transactional Outbox + retry |
| Нет маршрута (binding) в RabbitMQ | Публикация считается неуспешной, запись остаётся в Outbox | `mandatory: true` + `BasicReturn` |
| Потеря Publisher Confirm / таймаут | Соединение сбрасывается, возможна повторная публикация | `WaitForConfirmsOrDie` + идемпотентность |
| `PaymentsService` остановлен | Команды копятся в очереди до перезапуска сервиса | Durable queue + persistent messages |
| Сбой до сохранения в Inbox | Неподтверждённое сообщение доставляется повторно | Manual `BasicAck` |
| Сбой после записи в Inbox, но до `BasicAck` | Повтор распознаётся и игнорируется | `inbox_messages.message_id` PK + `ON CONFLICT` |
| Сбой во время списания | Незавершённая транзакция откатывается | PostgreSQL ACID |
| Сбой после списания до отправки результата | Результат зафиксирован в `payments_db.outbox_messages` | Transactional Outbox |
| Повтор команды оплаты (тот же или новый `MessageId`) | Повторного списания нет | `inbox_messages` + `payment_operations` + `UNIQUE(order_id)` |
| Повтор результата оплаты | Статус заказа не меняется, отправляется `ACK` | `UPDATE WHERE status='NEW' AND user_id=@u` |
| Противоречивый результат или чужой `user_id` | Статус не меняется, событие уходит в DLQ | `ProcessResultAsync` + `BasicNack(requeue: false)` |
| Конкурентное пополнение | Потерянных обновлений нет | CAS по `version` + retry |
| Конкурентное списание | Баланс не уходит в минус | CAS + `balance >= @amount` + `CHECK (balance >= 0)` |
| Повреждённый / неполный JSON | Не зацикливает воркер, уходит в `*.dlq` | `TryParseValidCommand` / `TryParseValidResult` + `JsonRequired` |
| Аварийное завершение воркера | Обработка возобновляется после истечения аренды | `locked_until_utc` + `FOR UPDATE SKIP LOCKED` |

---

## 6. Проверка и тестирование

### Автоматические юнит-тесты (`tests/VyshMarket.Tests`)
`dotnet test` запускает 4 тестовых класса — **44 тест-кейса xUnit**:
- **`OrderFlowTests` (20 кейсов):** атомарность `Order + Outbox`, валидация полей и лимита `NUMERIC(18, 2)`, публикация Outbox и ретраи при отказе брокера, отклонение `PaymentResultMessage` без поля `Succeeded` и с противоречивыми причинами, проверка `user_id`, запрет перехода `CANCELLED -> FINISHED`, различение дублей (`ACK`) и противоречий (`DLQ`).
- **`PaymentProcessorTests` (16 кейсов):** один счёт на пользователя, пополнение несуществующего счёта, лимит суммы и переполнение баланса, 6 кейсов poison-pill до Inbox, ветки `ACCOUNT_NOT_FOUND` и `INSUFFICIENT_FUNDS`, дубли по `MessageId` и `OrderId`, 20 параллельных дублей одного `OrderId`, повтор отклонённого заказа после пополнения.
- **`CasConcurrencyTests` (4 кейса):** повтор после `CasConflict`, выброс `CasRetryLimitExceededException`, 30 параллельных пополнений и гонка из 10 списаний + 3 пополнений с `Task.Yield()`.
- **`GatewayRoutingTests` (4 кейса):** сохранение статуса/JSON, проброс `Location` (`202 Accepted`), проброс `Retry-After` (`503`), структурированный `503` при недоступном сервисе.

### Postman-коллекция (32 сценария)
Импортируйте `postman/VyshMarket.postman_collection.json` и запустите через **Collection Runner** (или `npx newman run postman/VyshMarket.postman_collection.json`):
- шаг `01` создаёт уникальных пользователей через `{{$guid}}` и очищает переменные прошлых запусков — коллекцию можно гонять подряд без сброса БД;
- шаги `07`, `11`, `13` используют polling (до 30 повторов по 500 мс, пока заказ в статусе `NEW`);
- проверяются все основные ветки (`201`, `409`, `202 + Location`, `FINISHED`, `INSUFFICIENT_FUNDS`, `ACCOUNT_NOT_FOUND`, точные суммы, `version = 2`, `TOP_UP`/`DEBIT`) и негативные кейсы (шаги `15–32`, включая `404` при пополнении несуществующего счёта и `400` при переполнении `NUMERIC(18, 2)`).

### Быстрый прогон через `curl` (bash / macOS / Linux / Git Bash)

```bash
USER_ID="student-$(date +%s)"

curl -i -X POST http://localhost:8080/api/payments/accounts \
  -H "Content-Type: application/json" \
  -d "{\"userId\":\"$USER_ID\"}"

curl -X POST "http://localhost:8080/api/payments/accounts/$USER_ID/top-up" \
  -H "Content-Type: application/json" \
  -d '{"amount":300.00}'

curl -i -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d "{\"userId\":\"$USER_ID\",\"amount\":250.00,\"description\":\"Термос Горячий фикс\"}"

sleep 2
curl "http://localhost:8080/api/orders?userId=$USER_ID"
curl "http://localhost:8080/api/payments/accounts/$USER_ID/balance"
```

> В Windows PowerShell `curl` — алиас `Invoke-WebRequest`, поэтому удобнее использовать `curl.exe`, Swagger (`http://localhost:8080/swagger`) или Postman.

### Живые проверки отказоустойчивости в Docker

**Остановка `payments-service`:**
1. Создайте счёт с балансом `1000` и остановите сервис оплат: `docker compose stop payments-service`.
2. Создайте заказ (`POST /api/orders`) — вернётся `202 Accepted` (`NEW`).
3. Проверьте очередь: `docker compose exec rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged consumers` — в `orders.payment-requested` будет висеть 1 сообщение.
4. Запустите сервис: `docker compose start payments-service` — через пару секунд заказ станет `FINISHED`, а баланс уменьшится ровно на сумму заказа.

**Остановка `rabbitmq` (проверка Transactional Outbox):**
1. Остановите брокер: `docker compose stop rabbitmq`.
2. Создайте заказ (`POST /api/orders`) — вернётся `202 Accepted` (`NEW`), а в `orders_db.outbox_messages` запись останется с `published_at_utc IS NULL`.
3. Запустите брокер: `docker compose start rabbitmq` — Outbox-воркер сам дошлёт сообщение, и заказ перейдёт в `FINISHED`.

### Проверка инвариантов в PostgreSQL

```bash
docker compose exec payments-db psql -U payments -d payments_db
```

```sql
-- 1. Нет отрицательных балансов (ожидается 0 rows)
SELECT user_id, balance FROM accounts WHERE balance < 0;

-- 2. Нет повторных списаний по одному заказу (ожидается 0 rows)
SELECT order_id, COUNT(*) AS debit_count
FROM account_transactions
WHERE type = 'DEBIT'
GROUP BY order_id
HAVING COUNT(*) > 1;

-- 3. Баланс счёта совпадает с журналом операций (ожидается 0 rows)
SELECT a.user_id, a.balance,
       COALESCE(SUM(CASE WHEN t.type = 'TOP_UP' THEN t.amount WHEN t.type = 'DEBIT' THEN -t.amount ELSE 0 END), 0) AS calc
FROM accounts a
LEFT JOIN account_transactions t ON t.user_id = a.user_id
GROUP BY a.user_id, a.balance
HAVING a.balance <> COALESCE(SUM(CASE WHEN t.type = 'TOP_UP' THEN t.amount WHEN t.type = 'DEBIT' THEN -t.amount ELSE 0 END), 0);
```

---

## 7. Ограничения и инженерные решения

- **Учебная модель:** склад, корзина и аутентификация не внедрялись — по условию ТЗ `user_id` передаётся клиентом самостоятельно.
- **Eventual consistency:** сразу после `POST /api/orders` заказ возвращается в статусе `NEW`, итоговый статус выставляется асинхронно.
- **Границы гарантий:** повторная доставка опирается на восстановление временно недоступных компонентов и сохранность томов PostgreSQL/RabbitMQ; битые и противоречивые сообщения изолируются в `*.dlq`. Повторный HTTP-запрос `POST /api/orders` создаёт новый заказ (HTTP `Idempotency-Key` вне рамок задания; идемпотентность сделана для повторной доставки событий по заказу).
- **Почему `/health` в `OrdersService` проверяет только PostgreSQL:** при кратковременном рестарте RabbitMQ сервис заказов должен оставаться рабочим и принимать заказы в свой Outbox.
- **Почему прямой `Npgsql` вместо EF Core:** для Outbox, Inbox и CAS важен точный SQL (`FOR UPDATE SKIP LOCKED`, `ON CONFLICT DO NOTHING`, `WHERE version = @expectedVersion AND balance >= @amount`) и явный контроль транзакций.
- **Потокобезопасность `RabbitMQ.Client`:** `IModel` не потокобезопасен, поэтому `BasicAck`/`BasicNack` в консьюмерах и цикл публикации (`BasicPublish` + `BasicReturn` + `WaitForConfirmsOrDie`) в издателях обернуты в `lock`.
