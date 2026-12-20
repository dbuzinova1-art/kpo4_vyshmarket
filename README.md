# ВышМаркет — асинхронная система заказов и оплат (ДЗ №4 по КПО)

Микросервисный маркетплейс с асинхронным запуском оплаты заказа через RabbitMQ, двумя независимыми базами PostgreSQL, идемпотентным списанием (`effectively exactly-once` поверх доставки `at-least-once`) и конкурентной работой со счётом через `Compare-And-Swap`.

Остатки на складе, корзина и аутентификация по условию ТЗ в этом релизе не моделируются — фокус сделан на жизненном цикле заказа (`NEW` → `FINISHED` / `CANCELLED`), работе со счётом и предсказуемом поведении системы при дублях сообщений, параллельных запросах и временных сбоях компонентов.

---

## 1. Быстрый запуск

Для запуска проекта необходим Docker с поддержкой Docker Compose. Из корневого каталога репозитория выполните:

```bash
docker compose up
```

При первом запуске Docker автоматически соберёт образы микросервисов, запустит PostgreSQL и RabbitMQ. Схемы таблиц БД (`OrdersSchemaInitializer`, `PaymentsSchemaInitializer`) и топология брокера (`RabbitMqTopology`) создаются автоматически при старте приложений.

Дополнительные команды:

```bash
docker compose up -d --build   # пересборка и запуск в фоновом режиме
docker compose ps              # проверка состояния всех 6 контейнеров
docker compose down            # остановка контейнеров с сохранением данных в томах
docker compose down -v         # остановка и полная очистка томов БД и RabbitMQ
```

### Доступные сервисы и адреса

Все опубликованные порты привязаны к `127.0.0.1`:

| Сервис | Адрес |
|---|---|
| API Gateway | `http://localhost:8080` |
| Swagger API Gateway | `http://localhost:8080/swagger` |
| Swagger Orders Service | `http://localhost:8081/swagger` |
| Swagger Payments Service | `http://localhost:8082/swagger` |
| RabbitMQ Management UI | `http://localhost:15672` |
| Health Gateway (readiness) | `http://localhost:8080/health` |
| Liveness Gateway | `http://localhost:8080/health/live` |

Учётные данные RabbitMQ для локального Docker-окружения (заданы явно в `docker-compose.yml`, так как стандартный пользователь `guest` в RabbitMQ разрешён только с `localhost` и блокирует межконтейнерные подключения):
- Логин: `vyshmarket`
- Пароль: `vyshmarket_pass`

Для стабильного хранения данных в томе `rabbitmq_data` при пересоздании контейнера у брокера зафиксированы `hostname: rabbitmq` и `RABBITMQ_NODENAME: rabbit@rabbitmq`.

### Локальная сборка и юнит-тесты (без Docker)

В `Directory.Build.props` указан `net8.0` с `<RollForward>Major</RollForward>`, поэтому решение собирается на .NET 8, .NET 9 и .NET 10 SDK:

```bash
dotnet build -c Release
dotnet test -c Release --no-build
```

---

## 2. Архитектура

```mermaid
flowchart LR
    C[Клиент / Postman] --> G[API Gateway :8080]
    G -->|HTTP| O[Orders Service :8081]
    G -->|HTTP| P[Payments Service :8082]
    O --> OD[(Orders PostgreSQL)]
    P --> PD[(Payments PostgreSQL)]
    O -->|OrderPaymentRequested| R[RabbitMQ :5672]
    R -->|Запрос оплаты| P
    P -->|PaymentResult| R
    R -->|Результат оплаты| O
```

- **API Gateway** выполняет чистую маршрутизацию HTTP-запросов (`DownstreamProxy`: пробрасывает статус, тело, `Location` и `Retry-After`), отдаёт общий Swagger и агрегированный `/health`, не содержит бизнес-логики и не ходит в БД или брокер.
- **Orders Service** отвечает за создание заказов, хранение их состояния (`orders_db`), отправку задач на оплату через Outbox и идемпотентную обработку результатов оплаты.
- **Payments Service** отвечает за счета пользователей, журнал операций (`payments_db`), пополнение баланса через CAS и асинхронное проведение платежей через Inbox + Outbox.
- Каждый микросервис использует собственную базу данных PostgreSQL и свой Docker-том. Прямой доступ одного сервиса к базе данных другого отсутствует.
- Взаимодействие `Orders Service` и `Payments Service` при оплате заказа выполняется асинхронно через RabbitMQ.

### Состав решения (`VyshMarket.sln`)

| Проект | Назначение и границы |
|---|---|
| **`src/VyshMarket.Shared`** | Контракты DTO (`OrderContracts`, `PaymentContracts`), общие ограничения `MoneyLimits` под `NUMERIC(18, 2)`, контракты сообщений (`OrderPaymentRequestedMessage`, `PaymentResultMessage`), имена очередей (`QueueNames`), порт `IMessagePublisher` и `ServiceErrorResponse`. Ноль внешних пакетов. |
| **`src/VyshMarket.ApiGateway`** | Прозрачный HTTP-прокси `DownstreamProxy`, Swagger UI и `/health`. При недоступности сервиса отдаёт `503 Service Unavailable` с полем `service`. |
| **`src/VyshMarket.OrdersService`** | Заказы (`Order`, `OrderCommandService`, `PostgresOrderStore`), `OrderOutboxPublisherWorker` и `PaymentResultConsumerWorker`. |
| **`src/VyshMarket.PaymentsService`** | Счета, журнал операций и CAS (`Account`, `PaymentCommandProcessor`, `CasRetryHelper`, `PostgresPaymentStore`), три фоновых воркера (`OrderPaymentConsumerWorker`, `PaymentInboxProcessorWorker`, `PaymentOutboxPublisherWorker`). |
| **`tests/VyshMarket.Tests`** | 44 xUnit тест-кейса на потокобезопасных in-memory двойниках хранилищ (без зависимости от Docker). |

### Схема данных в PostgreSQL

**База `orders_db` (`OrdersSchemaInitializer`):**
- `orders` — `id (PK)`, `user_id`, `amount NUMERIC(18,2) CHECK (amount > 0)`, `description`, `status CHECK ('NEW', 'FINISHED', 'CANCELLED')`, `failure_reason`, `created_at_utc`, `updated_at_utc`; индекс `(user_id, created_at_utc DESC)`.
- `outbox_messages` — `id (PK)`, `routing_key`, `payload`, `created_at_utc`, `published_at_utc`, `locked_until_utc`, `attempts`, `last_error`; частичный индекс `WHERE published_at_utc IS NULL`.

**База `payments_db` (`PaymentsSchemaInitializer`):**
- `accounts` — `user_id (PK)`, `balance NUMERIC(18,2) CHECK (balance >= 0)`, `version BIGINT`, `created_at_utc`, `updated_at_utc`. Первичный ключ `user_id` гарантирует не более одного счёта на пользователя.
- `account_transactions` — журнал операций (`TOP_UP` / `DEBIT`, `amount`, `balance_after`, `order_id`). Частичный уникальный индекс `ux_account_transactions_order_id ON (order_id) WHERE order_id IS NOT NULL` запрещает дважды списать один заказ.
- `payment_operations` — `order_id (PK)`, `user_id`, `amount`, `succeeded`, `failure_reason`. Фиксирует итог обработки заказа (как успешный, так и отказ).
- `inbox_messages` — `message_id (PK)`, `order_id`, `payload`, `status CHECK ('PENDING', 'PROCESSED')`, `received_at_utc`, `processed_at_utc`, `locked_until_utc`, `attempts`, `last_error`.
- `outbox_messages` — таблица исходящих событий `PaymentResultMessage`.

---

## 3. Основной сценарий работы

```mermaid
sequenceDiagram
    participant C as Клиент
    participant G as API Gateway
    participant O as Orders Service
    participant OD as Orders DB
    participant R as RabbitMQ
    participant P as Payments Service
    participant PD as Payments DB

    C->>G: POST /api/orders
    G->>O: Создание заказа
    O->>OD: BEGIN
    O->>OD: INSERT Order (NEW)
    O->>OD: INSERT Outbox
    O->>OD: COMMIT
    O-->>G: 202 Accepted + Location
    G-->>C: NEW + orderId

    O->>R: OrderPaymentRequested (mandatory=true)
    R-->>O: Publisher Confirm
    R->>P: Доставка команды
    P->>PD: INSERT Inbox (ON CONFLICT DO NOTHING)
    P-->>R: Manual ACK

    P->>PD: BEGIN
    P->>PD: Проверка payment_operations
    P->>PD: Проверка счёта и баланса
    alt Оплата успешна
        P->>PD: CAS-списание и DEBIT
    else Оплата отклонена
        P->>PD: Фиксация причины отказа
    end
    P->>PD: INSERT payment_operations + Outbox
    P->>PD: UPDATE Inbox = PROCESSED
    P->>PD: COMMIT

    P->>R: PaymentResult (mandatory=true)
    R-->>P: Publisher Confirm
    R->>O: Результат оплаты
    O->>OD: UPDATE orders WHERE id=@id AND user_id=@u AND status='NEW'
    O-->>R: Manual ACK (или NACK -> DLQ при противоречии)

    C->>G: GET /api/orders/{id}?userId=...
    G->>O: Получение статуса
    O-->>G: FINISHED / CANCELLED
    G-->>C: Итоговый статус
```

*(Показана логическая последовательность; фоновая публикация и обработка выполняются асинхронно параллельно с отправкой HTTP-ответа `202 Accepted`.)*

---

## 4. API

Все маршруты доступны через API Gateway (`http://localhost:8080`) и документированы в Swagger UI с XML-комментариями:

| Метод и маршрут | Сервис | Коды ответа и описание |
|---|---|---|
| `POST /api/payments/accounts` | Payments | Открыть счёт (`{ "userId": "..." }`) → `201 + Location`, `400`, `409`, `503` |
| `POST /api/payments/accounts/{userId}/top-up` | Payments | Пополнить счёт (`{ "amount": 300.00 }`) через CAS → `200`, `400`, `404`, `503` (`ACCOUNT_BUSY` + `Retry-After`) |
| `GET /api/payments/accounts/{userId}/balance` | Payments | Текущий баланс и `version` счёта → `200`, `400`, `404`, `503` |
| `GET /api/payments/accounts/{userId}/transactions` | Payments | Журнал операций (`TOP_UP` и `DEBIT`) → `200`, `400`, `404`, `503` |
| `POST /api/orders` | Orders | Создать заказ (`{ "userId", "amount", "description" }`) → `202 + Location` (`NEW`), `400`, `503` |
| `GET /api/orders?userId={userId}` | Orders | Список заказов пользователя (`userId` обязателен) → `200`, `400`, `503` |
| `GET /api/orders/{orderId}?userId={userId}` | Orders | Статус конкретного заказа (`userId` обязателен) → `200`, `400`, `404`, `503` |
| `GET /health`, `GET /health/live` | Gateway | Readiness (проверка сервисов и их БД) и Liveness (`200` / `503`) |

---

## 5. Обеспечение надёжности и согласованности

### Transactional Outbox
При создании заказа `OrdersService` в рамках одной локальной SQL-транзакции сохраняет заказ со статусом `NEW` и сообщение `OrderPaymentRequestedMessage` в таблицу `outbox_messages`. Если транзакция откатывается, не сохраняется ни заказ, ни сообщение. Если транзакция зафиксирована, задача на оплату уже находится в долговременном хранилище независимо от текущей доступности RabbitMQ.

Фоновый воркер (`OrderOutboxPublisherWorker`) выбирает неопубликованные записи, публикует их в RabbitMQ с `Persistent = true`, `mandatory: true`, обработчиком `BasicReturn` и `WaitForConfirmsOrDie(5s)` и проставляет `published_at_utc` только после подтверждения брокера и отсутствия возврата из-за немаршрутизируемого ключа. При сбое соединение сбрасывается (`ResetConnection`), а запись остаётся в Outbox и повторяется с экспоненциальной задержкой до 30 секунд. Аналогичный механизм используется в `PaymentsService` (`PaymentOutboxPublisherWorker`) для публикации результата оплаты.

### Transactional Inbox
`PaymentsService` (`OrderPaymentConsumerWorker`) валидирует входящую команду (`TryParseValidCommand`; битые сообщения сразу отправляются в `orders.payment-requested.dlq`) и сохраняет её в `inbox_messages` через `INSERT ... ON CONFLICT (message_id) DO NOTHING`. Подтверждение RabbitMQ (`BasicAck`) отправляется только после успешного сохранения в PostgreSQL или обнаружения ранее сохранённого дубликата. После этого ответственность за обработку переходит от брокера к базе `payments_db`.

Фоновый `PaymentInboxProcessorWorker` выполняет бизнес-операцию в локальной транзакции: проверка `inbox_messages` под `FOR UPDATE`, проверка `payment_operations` по `order_id`, CAS-списание и запись `DEBIT` (или фиксация отказа), сохранение итога в `payment_operations`, вставка `PaymentResultMessage` в `outbox_messages` и перевод Inbox-записи в `PROCESSED`. При откате транзакции бизнес-данные не меняются, а запись остаётся доступной для повторной обработки.

### Идемпотентность и effectively exactly-once
RabbitMQ используется с семантикой доставки **`at-least-once`**. Одно и то же сообщение может быть доставлено повторно, например при потере подтверждения или аварийном завершении процесса. Система не предполагает, что брокер обеспечивает доставку `exactly-once`.

Вместо этого на уровне бизнес-операции реализуется **`effectively exactly-once`**: для одного заказа успешное списание фиксируется не более одного раза. Защита обеспечивается комплексом механизмов:
1. Уникальным `message_id` в `inbox_messages` (`PRIMARY KEY` + `ON CONFLICT DO NOTHING`).
2. Первичным ключом `order_id` в таблице `payment_operations`.
3. Частичным уникальным индексом `ux_account_transactions_order_id` по `order_id` в журнале списаний.
4. Атомарным сохранением списания, `payment_operations`, `outbox_messages` и статуса Inbox в одной SQL-транзакции.
5. Идемпотентным обновлением заказа в `OrdersService` строго из статуса `NEW` с проверкой `user_id` (дубликат подтверждается `BasicAck`, а противоречащий результат или чужой `user_id` отправляется в `payments.result.dlq`).

Результат неуспешной оплаты также фиксируется в `payment_operations`, поэтому повторная доставка события уже отклонённого заказа не приведёт к внезапному списанию после последующего пополнения счёта.

### Конкурентное изменение баланса (CAS)
Для защиты баланса от потерянных обновлений применяется оптимистическая блокировка Compare-And-Swap (`IsolationLevel.ReadCommitted` + колонка `version`). Перед изменением баланса считываются `(balance, version)`, а обновление выполняется только при совпадении версии и достаточном балансе:

```sql
UPDATE accounts
SET balance = @newBalance,
    version = @newVersion,
    updated_at_utc = @now
WHERE user_id = @userId
  AND version = @expectedVersion
  AND balance >= @amount;
```

Если `UPDATE` обновил `0` строк из-за параллельной операции, транзакция откатывается и `CasRetryHelper` (до 25 попыток с коротким случайным джиттером) перечитывает актуальное состояние. Ограничение `CHECK (balance >= 0)` в PostgreSQL дополнительно запрещает отрицательный баланс, а `MoneyLimits` исключает переполнение `NUMERIC(18, 2)`. Если все 25 попыток исчерпаны при синхронном пополнении, `CasRetryLimitExceededException` преобразуется в HTTP `503` (`ACCOUNT_BUSY` + `Retry-After: 1`); при фоновой оплате из Inbox заказ не отменяется, а задача повторяется позже с backoff.

### Обработка фоновых задач (`FOR UPDATE SKIP LOCKED` + аренда)
Захват задач из Outbox/Inbox выполняется короткой транзакцией с `FOR UPDATE SKIP LOCKED` и временной арендой `locked_until_utc = NOW() + 30s`, чтобы сетевое взаимодействие с RabbitMQ выполнялось вне транзакции БД. В Outbox-воркерах размер пачки ограничен `5` сообщениями (при таймауте подтверждения `5s` на сообщение вся пачка укладывается в `25s < 30s`). Тем не менее истечение аренды при зависании процесса теоретически может привести к повторной обработке — корректность при этом гарантируют перечисленные выше механизмы идемпотентности.

### Матрица отказоустойчивости

| Сбой | Поведение системы | Механизм |
|---|---|---|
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
| Повтор результата оплаты | Статус заказа повторно не изменяется, уходит `ACK` | Условный `UPDATE WHERE status='NEW' AND user_id=@u` |
| Противоречивый результат или чужой `user_id` | Статус не меняется, событие изолируется в DLQ | `ProcessResultAsync` + `BasicNack(requeue: false)` |
| Конкурентное пополнение | Потерянных обновлений нет | CAS по `version` + retry |
| Конкурентное списание | Баланс не уходит в минус | CAS + `balance >= @amount` + `CHECK (balance >= 0)` |
| Повреждённый / неполный JSON | Не зацикливает воркер, уходит в `*.dlq` | `TryParseValidCommand` / `TryParseValidResult` + `JsonRequired` |
| Аварийное завершение воркера | Обработка возобновляется после истечения аренды | `locked_until_utc` + `FOR UPDATE SKIP LOCKED` |

---

## 6. Проверка и тестирование

### Автоматические юнит-тесты (`tests/VyshMarket.Tests`)
Запуск `dotnet test` прогоняет 4 тестовых класса — **44 тест-кейса xUnit**:
- **`OrderFlowTests` (20 кейсов):** атомарность `Order + Outbox`, валидация некорректных полей и переполнения `NUMERIC(18, 2)`, публикация Outbox и ретраи при сбое брокера, отклонение `PaymentResultMessage` без поля `Succeeded` и с противоречивыми причинами отказа, проверка `user_id` заказа, запрет перехода `CANCELLED → FINISHED` и различение дубликатов (`ACK`) от противоречий (`DLQ`).
- **`PaymentProcessorTests` (16 кейсов):** запрет второго счёта, пополнение несуществующего счёта, лимит суммы и переполнение баланса, 6 кейсов poison-pill до Inbox, ветки `ACCOUNT_NOT_FOUND` и `INSUFFICIENT_FUNDS` (с проверкой Outbox и отсутствия `DEBIT`), дубликаты по `MessageId` и `OrderId`, **20 параллельных дублей одного `OrderId`**, а также повтор отклонённого заказа после пополнения счёта.
- **`CasConcurrencyTests` (4 кейса):** ретрай после `CasConflict`, выброс `CasRetryLimitExceededException` при исчерпании лимита, 30 параллельных пополнений и гонка из 10 списаний + 3 пополнений с `Task.Yield()`.
- **`GatewayRoutingTests` (4 кейса):** сохранение статуса/JSON, проброс `Location` (`202 Accepted`), проброс `Retry-After` (`503`), структурированный `503` при недоступном downstream.

### Postman-коллекция (32 сценария)
Импортируйте `postman/VyshMarket.postman_collection.json` и запустите через **Collection Runner** (или `npx newman run postman/VyshMarket.postman_collection.json`):
- шаг `01` создаёт уникальных пользователей через `{{$guid}}` и очищает переменные прошлых запусков — коллекцию можно запускать многократно подряд без сброса БД;
- шаги `07`, `11`, `13` используют **polling** (до 30 повторов по 500 мс, пока статус `NEW`) вместо хрупкой фиксированной паузы;
- проверяются все позитивные ветки (`201`, `409`, `202 + Location`, `FINISHED`, `INSUFFICIENT_FUNDS`, `ACCOUNT_NOT_FOUND`, точные суммы, `version = 2`, записи `TOP_UP`/`DEBIT`) и негативные кейсы (шаги `15–32`, включая `404` при пополнении несуществующего счёта и `400` при переполнении `NUMERIC(18, 2)`).

### Воспроизводимый прогон через `curl` (bash / macOS / Linux / Git Bash)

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

> **Примечание для Windows PowerShell:** в PowerShell `curl` — алиас `Invoke-WebRequest`; используйте `curl.exe` или коллекцию Postman / Swagger UI (`http://localhost:8080/swagger`).

### Живые сценарии отказоустойчивости в Docker

**Сценарий 1 — остановка `payments-service`:**
1. Создайте счёт с балансом `1000`, затем остановите сервис оплат: `docker compose stop payments-service`.
2. Создайте заказ (`POST /api/orders`) — вернётся `202 Accepted` (`NEW`).
3. Проверьте очередь: `docker compose exec rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged consumers` — в `orders.payment-requested` висит 1 сообщение.
4. Запустите сервис: `docker compose start payments-service` → через 1–2 с заказ станет `FINISHED`, а баланс спишется ровно один раз.

**Сценарий 2 — остановка `rabbitmq` (демонстрация Transactional Outbox):**
1. Остановите брокер: `docker compose stop rabbitmq`.
2. Создайте заказ (`POST /api/orders`) — вернётся `202 Accepted` (`NEW`), а в `orders_db.outbox_messages` появится запись с `published_at_utc IS NULL` и растущим `attempts`.
3. Запустите брокер: `docker compose start rabbitmq` → Outbox-воркер автоматически дошлёт сообщение, и заказ перейдёт в `FINISHED`.

### Проверка инвариантов напрямую в PostgreSQL

```bash
# Подключение к payments_db:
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

-- 3. Баланс каждого счёта совпадает с журналом операций (ожидается 0 rows)
SELECT a.user_id, a.balance,
       COALESCE(SUM(CASE WHEN t.type = 'TOP_UP' THEN t.amount WHEN t.type = 'DEBIT' THEN -t.amount ELSE 0 END), 0) AS calc
FROM accounts a
LEFT JOIN account_transactions t ON t.user_id = a.user_id
GROUP BY a.user_id, a.balance
HAVING a.balance <> COALESCE(SUM(CASE WHEN t.type = 'TOP_UP' THEN t.amount WHEN t.type = 'DEBIT' THEN -t.amount ELSE 0 END), 0);
```

---

## 7. Границы гарантий и инженерные решения

- **Модель предметной области:** проект реализует учебную модель интернет-магазина без склада, корзины и аутентификации — `user_id` передаётся клиентом самостоятельно по условию задания.
- **Eventual consistency:** сразу после `POST /api/orders` заказ возвращается в статусе `NEW`; итоговый статус `FINISHED` или `CANCELLED` устанавливается асинхронно.
- **Условия гарантий:** повторная доставка опирается на восстановление временно недоступных компонентов и сохранность томов PostgreSQL и RabbitMQ; повреждённые и противоречивые сообщения изолируются в `*.dlq` и требуют отдельного разбора.
- **Повторный HTTP `POST /api/orders`:** каждый HTTP-запрос создаёт новый заказ с новым `OrderId` (механизм HTTP `Idempotency-Key` не входит в заявленные гарантии; идемпотентность реализована на уровне повторной доставки событий по заказу).
- **Почему `/health` в `OrdersService` проверяет только PostgreSQL:** при кратковременном рестарте RabbitMQ сервис заказов должен оставаться доступным и продолжать принимать заказы в свой Outbox.
- **Почему прямой `Npgsql` вместо EF Core:** для Outbox, Inbox и CAS нужен явный контроль SQL (`FOR UPDATE SKIP LOCKED`, `ON CONFLICT DO NOTHING`, `WHERE version = @expectedVersion AND balance >= @amount`) и границ транзакций.
- **Потокобезопасность `RabbitMQ.Client`:** `IModel` не потокобезопасен, поэтому `BasicAck`/`BasicNack` в консьюмерах и весь цикл `Publish` + `BasicReturn` + `WaitForConfirmsOrDie` в издателях защищены через `lock`.
