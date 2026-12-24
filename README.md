# Trip Service — лабораторная работа 4

Сервис поездок с HTTP и gRPC API, хранением маршрутов в PostgreSQL, опросом координат через Push Service и обработкой команд из Kafka.

Материалы индивидуальной защиты: [презентация, речь, архитектурные решения, вопросы и демо](docs/defense/README.md). Они описывают текущую реализацию лабораторных 1–4 и её ограничения.

## Запуск

Требования: Go 1.27.1, GNU Make, protoc (проверено с 33.1), golangci-lint v2 и окружение `tripgoctl` для работы 4. В Windows команды Make удобно запускать через Git Bash или WSL. Генераторы protobuf, OpenAPI и mockgen закреплены в `go.mod` как Go tools.

```sh
cp .env.example .env
tripgoctl environment start
tripgoctl connect
# connect записывает адреса БД, OTLP, Push gRPC и Kafka в .env
make generate
make migrate
make run
```

Не перезаписывайте `.env` после `connect`. Make загружает его автоматически. Для запуска через `go run ./cmd/trip-service` сначала экспортируйте переменные в окружение процесса. Обязательные переменные проверяются при запуске; их примеры находятся в `.env.example`.

## Архитектура

| Слой | Пакеты | Ответственность |
|---|---|---|
| Домен | `internal/domain` | Поездки, координаты, статусы, переходы и доменные ошибки |
| Сценарии приложения | `internal/usecase` | Создание, получение и завершение поездки, сохранение маршрута, обработка команды с inbox |
| HTTP | `internal/http` | Декодирование JSON, проверка структуры запроса, преобразование моделей и ошибок в HTTP |
| gRPC | `internal/grpc` | Преобразование protobuf, обработчики пяти методов, маппинг ошибок, interceptor |
| Обработка сообщений | `internal/consumer/tripcommands` | Разбор JSON-команды и вызов сценария приложения |
| Репозитории | `internal/repository` | Запросы к PostgreSQL с учётом текущей транзакции |
| Исходящие адаптеры | `internal/gateway` | Push Service и публикация события после завершения поездки |
| Инфраструктура | `internal/infra`, `internal/db` | Клиенты Kafka и PostgreSQL, транзакции, OpenTelemetry и логирование |
| Фоновые компоненты | `internal/worker/positions` | Сканер устаревших координат и ограниченный пул воркеров |
| Сборка приложения | `cmd/trip-service` | Конфигурация, создание зависимостей, запуск и остановка компонентов |

```text
HTTP handlers ----+
                 +--> create/get/finish/position usecase --> repository --> PostgreSQL
gRPC handlers ----+

Kafka command --> command usecase --> TxManager + inbox + общий create
finish --> Completion decorator --> Kafka Publisher --> trip.events.v1
сканер --> очередь --> воркеры --> gRPC Push gateway
```

HTTP и gRPC вызывают одни и те же объекты usecase. Домен и usecase не импортируют Kafka или protobuf; сгенерированные типы остаются на транспортной границе. Бизнес-валидация создания собрана в `CreateTripDTO.Validate`, валидация координат маршрута — в position usecase.

Интерфейсы объявлены на стороне потребителя. Контракты репозиториев и менеджера транзакций находятся в пакетах usecase, обычно в `contract.go`. Интерфейсы usecase для HTTP находятся в `internal/http/trip/{create,get,finish}/contract.go`, для gRPC — в пакетах обработчиков `internal/grpc/trip`. Контракты inbox, создания поездки и транзакций для команды объявлены в `internal/usecase/trip/command`.

Так потребитель задаёт минимальный набор нужных операций и не зависит от конкретного клиента БД или транспорта. Это позволяет подменять зависимости сгенерированными gomock-моками.

Composition root находится в `cmd/trip-service/main.go`. `internal/container` и прежний адаптер `internal/delivery/http` сохранены для совместимости; текущий `main` их не использует.

HTTP получает логгер, tracer и инструменты метрик через `RouterDeps`, поэтому не импортирует инфраструктуру. Экземпляр `telemetry.Runtime` создаётся в `main` и владеет метриками и функцией завершения SDK. Старые `Init`, `GlobalMetrics` и регистрация измерений пула сохранены для совместимости с адаптерами и интеграционными тестами работ 3–4; текущий HTTP-код и сборка приложения от `GlobalMetrics` не зависят.

SQL основных операций с поездками строится через `squirrel` с параметрами PostgreSQL. `TxManager` явно открывает транзакции с `READ COMMITTED`: уникальный частичный индекс защищает создание от двух активных поездок у водителя, а `SELECT … FOR UPDATE` сериализует завершения одной поездки. Повторный `Do` использует транзакцию из контекста. Ошибка и паника вызывают rollback; паника затем передаётся внешнему обработчику.

Валидация создания возвращает доменный `ValidationError` с полем и причиной; `errors.Is(err, ErrInvalidRequest)` продолжает работать для HTTP, gRPC и Kafka. Ограничения импортов между слоями проверяются `depguard`. Все обязательные линтеры включены; исключений по каталогам, файлам и текстам диагностик в `.golangci.yml` нет. Точечные `nolint` в исходниках сопровождаются объяснением причины.

### Принятые решения

1. Оба транспорта используют общие сценарии приложения и доменные ошибки.
2. Создание поездки и история статусов записываются в одной транзакции. Завершение использует блокировку строки и доменную операцию `Trip.Finish`.
3. Маппинг ошибок собран отдельно на каждой транспортной границе; внутренние ошибки не передаются клиентам.
4. Публикация события вынесена в декоратор завершения. Сбой Kafka после commit не откатывает поездку.
5. Inbox хранит обработанные `command_id`; запись inbox и создание поездки выполняются в одной транзакции.
6. Клиент Push Service создаёт одно gRPC-соединение и переиспользует его. Интерфейс воркеров остаётся прежним.
7. `otelpgx` создаёт DB-спаны, query tracer записывает метрику длительности с атрибутами каталога телеметрии.

## gRPC API

Сервис: `tripgo.trip.v1.TripService`. Контракт находится в `contracts/proto/trip/v1/trip_service.proto`, сгенерированный код — в `internal/generated/trip/v1`.

| Метод | Назначение |
|---|---|
| `CreateTrip` | Создать поездку |
| `GetTrip` | Получить поездку |
| `FinishTrip` | Завершить поездку и попытаться опубликовать событие |
| `AddPosition` | Сохранить координату |
| `ListPositions` | Получить маршрут |
| `WatchTripPositions` | Получать новые координаты серверным потоком, дополнительное задание |

Включены reflection и стандартный health check `grpc.health.v1.Health`. Времена представлены `google.protobuf.Timestamp`, стоимость — `int64`, статус — enum с `TRIP_STATUS_UNSPECIFIED = 0`.

| Ошибка | gRPC | HTTP |
|---|---|---|
| Валидация | `INVALID_ARGUMENT` | 400 |
| `ErrTripNotFound` | `NOT_FOUND` | 404 |
| `ErrTripCompleted` | `FAILED_PRECONDITION` | 409 |
| `ErrDriverBusy` | `ALREADY_EXISTS` | 409 |
| Прочее | `INTERNAL` | 500 |

Маппинг gRPC собран в `internal/grpc/domainerror`, HTTP — в `internal/http/domainerror`. HTTP-ошибки возвращаются в формате Problem Details с `application/problem+json`.

```sh
grpcurl -plaintext localhost:9091 list
grpcurl -plaintext -d '{"trip_id":"UUID"}' localhost:9091 tripgo.trip.v1.TripService/GetTrip
```

## Push Service и опрос координат

Сканер периодически выбирает активные поездки с устаревшими координатами. Если координат ещё нет, возраст считается от `started_at`. Поездки поступают в ограниченную очередь; фиксированное число воркеров отправляет `REQUEST_POSITION` через gRPC `tripgo.push.v1.PushService/SendPush`.

Повторная постановка поездки дедуплицируется. Новая координата отменяет ожидающий запрос. При переполнении очереди задача учитывается как `dropped`, а поездка рассматривается на следующем тике. Воркеры не блокируют сканер.

По умолчанию сервис использует gRPC Push gateway (`PUSH_TRANSPORT=grpc`, адрес `PUSH_GRPC_ADDR`). Для HTTP-реализации задайте `PUSH_TRANSPORT=http` и `PUSH_HTTP_URL`. Выбор происходит один раз при запуске; интерфейс и код воркеров при переключении не менялись. Изменения usecase относятся к общей валидации, телеметрии координат и новому сценарию команд.

## Дополнительные задания работы 4

### Сквозная трассировка

W3C TraceContext проходит через gRPC metadata и Kafka headers. Producer создаёт `publish`, consumer извлекает контекст и продолжает трейс в `consume`, запросы создания поездки в БД входят в этот же трейс. Это проверяют `TestPublishConsumeTrace` и интеграционный тест Kafka с экспортом в OTLP. Stream-interceptor добавляет трассировку, логи, метрики и восстановление после паник для `WatchTripPositions`.

### WatchTripPositions

Подписка передаёт новые координаты после успешного commit, независимо от того, сохранены они через HTTP или gRPC. Историю маршрута следует получать через `ListPositions`: поток не воспроизводит старые точки.

```sh
grpcurl -plaintext -d '{"trip_id":"UUID"}' localhost:9091 tripgo.trip.v1.TripService/WatchTripPositions
```

После открытия подписки в другом терминале сохраните координату:

```sh
grpcurl -plaintext -d "{\"trip_id\":\"$TRIP_ID\",\"coordinates\":{\"latitude\":59.94,\"longitude\":30.32},\"recorded_at\":\"$(date -u +%Y-%m-%dT%H:%M:%SZ)\"}" localhost:9091 tripgo.trip.v1.TripService/AddPosition
```

Несколько подписчиков получают каждую новую точку. `WATCH_POSITION_BUFFER=32` задаёт размер отдельного буфера каждого подписчика. Публикация неблокирующая: при переполнении закрывается только медленный поток с `RESOURCE_EXHAUSTED`. Горутина отправки, заблокированная flow control gRPC, освобождается при закрытии транспорта после возврата обработчика.

Завершение поездки закрывает её подписки сразу после commit, до попытки публикации события Kafka. Подписка на уже завершённую поездку заканчивается без точек. При остановке сервиса hub закрывается перед `GracefulStop`, поэтому открытые подписки не удерживают shutdown. Отмена клиентского контекста удаляет подписку. Регистрация подписки до проверки статуса исключает зависание при одновременном завершении поездки.

Hub находится в памяти одного экземпляра сервиса. Для нескольких реплик потребуется общий канал доставки координат между экземплярами. Domain/usecase не зависят от hub: уведомления добавлены декораторами в composition root.

При штатном finish поток досылает все накопленные координаты и ждёт завершения отправителя перед возвратом EOF. Переполнение буфера и отмена клиента прерывают отправку. В начале shutdown health переводится в `NOT_SERVING`; ожидание закрытия потоков ограничено общим бюджетом остановки.

Тесты с `-race -count=2` и `goleak` проверяют нескольких подписчиков, закрытие при finish, гонку finish с подпиской, отмену, shutdown и медленный клиент, в том числе через настоящий gRPC-транспорт в памяти.

## Kafka

| Топик | Ключ | Назначение |
|---|---|---|
| `trip.events.v1` | `trip_id` | JSON-событие `TripCompletedEvent` |
| `trip.commands.v1` | `driver_id` | JSON-команда `CreateTripCommand`, группа `trip-service` |
| `trip.commands.v1.dlq` | Исходный ключ | Необработанные команды |

Событие содержит `event_id`, `event_type=trip.completed`, `trip_id`, `user_id`, `driver_id`, `price`, `started_at`, `finished_at`, `occurred_at`. UUID события генерируется один раз. Заголовки `event_id` и `event_type` совпадают с телом, `content-type=application/json`. Все времена — UTC RFC 3339.

Команды публикуются через Redpanda Console по адресу из `tripgoctl connect`. Ключ сообщения должен совпадать с `driver_id`:

```json
{
  "command_id": "3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73",
  "user_id": "5cb72c04-7650-45c9-a79b-bcdba0631e0c",
  "driver_id": "8860b315-ec86-42eb-a17c-7c163d721ff5",
  "start_point": { "latitude": 59.9398, "longitude": 30.3146 },
  "end_point": { "latitude": 59.9290, "longitude": 30.3626 },
  "price": 1450,
  "issued_at": "2026-08-24T12:00:00Z"
}
```

Неизвестные JSON-поля игнорируются. Обязательные поля, UUID, время и диапазоны координат проверяются. Ключ по водителю сохраняет порядок его команд в одной партиции; ключ события группирует события поездки для внешних потребителей.

### Обработка команды и ошибок

```text
poll, autocommit выключен
  --> партиции обрабатываются параллельно с ограничением CONSUMER_WORKERS
  --> внутри одной партиции сообщения обрабатываются последовательно
  --> валидная команда: TxManager --> блокировка command_id --> проверка inbox
      --> повтор: результат duplicate
      --> новая: общий create + processed_commands --> commit БД
  --> ошибка обработки: исходные key/body/headers --> подтверждённая публикация в DLQ
  --> после успешной обработки или DLQ: commit Kafka offset
```

Создание поездки и запись inbox выполняются в одной транзакции. Транзакционная advisory-блокировка по `command_id` защищает от параллельной доставки: повтор определяется до попытки создания поездки. Внутренний create вызывается без счётчика и лога; они записываются после внешнего commit.

Гарантия доставки — at-least-once. Падение после commit БД до commit offset приводит к повторной доставке и результату `duplicate`. Коммит до сохранения мог бы потерять команду.

Ретраев бизнес-обработки нет: ошибки направляются в DLQ. Если не подтверждена сама публикация в DLQ или commit offset, offset не продвигается. Перед следующей попыткой consumer выдерживает `CONSUMER_RETRY_BACKOFF` (по умолчанию `1s`); отмена контекста прерывает ожидание. Лог неполной доставки содержит топик, партицию и offset. Повторная доставка в DLQ возможна.

DLQ сохраняет исходные тело и ключ, добавляя заголовки `dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`, `dlq.original_offset`, `dlq.occurred_at`. Контекст трассировки обновляется при публикации. После успешной DLQ партиция переходит к следующим сообщениям. Исправленные команды можно отправить обратно вручную после разбора причины ошибки.

Причины `dlq.reason`: `decode_error` — сообщение не удалось декодировать, `invalid_request` — ошибка валидации, `driver_busy` — водитель занят, `processing_failed` — прочая ошибка обработки, включая сбой БД. Причина одинакова в заголовке DLQ и в логе.

### Где может потеряться событие

Событие может потеряться при падении процесса между commit БД и publish или при недоступности брокера. После commit публикация использует `context.WithoutCancel`: отмена клиентского запроса не прерывает отправку, значения контекста и трейс сохраняются, время отправки ограничено собственным таймаутом брокера. Завершённая поездка не откатывается, ошибка публикации не превращается в ошибку ответа клиенту.

Сбой публикации записывается в Error-лог и `tripgo.events.published{result="error"}`. При падении процесса до publish метрика тоже может не успеть записаться. Transactional outbox в этой работе не реализован.

## Конфигурация

Актуальные переменные перечислены в `.env.example`. Адреса учебных зависимостей записывает `tripgoctl connect`.

| Переменная | Значение или назначение |
|---|---|
| `HTTP_ADDR` | `:8080` |
| `GRPC_ADDR` | `:9091` |
| `LOG_LEVEL` | `info` |
| `SHUTDOWN_TIMEOUT` | `10s`, общий бюджет остановки |
| `DATABASE_URL` | Обязательный адрес PostgreSQL |
| `DATABASE_CONNECT_TIMEOUT` | `5s` |
| `DATABASE_QUERY_TIMEOUT` | `3s` |
| `DATABASE_MAX_CONNS` | `10` |
| `DATABASE_MIN_CONNS` | `2` |
| `DATABASE_MAX_CONN_LIFETIME` | `30m` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Обязательный адрес OTLP collector; схема `https` сохраняет TLS |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `http/protobuf` (по умолчанию) или `grpc`; порт должен соответствовать протоколу |
| `OTEL_TRACES_SAMPLER`, `OTEL_TRACES_SAMPLER_ARG` | Настройки семплирования, которые читает OpenTelemetry SDK |
| `POSITION_CHECK_INTERVAL` | `30s`, период сканирования |
| `POSITION_STALE_AFTER` | `60s`, возраст устаревших координат |
| `POSITION_WORKERS` | `4` |
| `POSITION_QUEUE_SIZE` | `100` |
| `PUSH_GRPC_ADDR` | Обязательный адрес Push Service |
| `PUSH_TRANSPORT` | `grpc` по умолчанию; `http` для прежнего транспорта |
| `PUSH_HTTP_URL` | Обязателен при `PUSH_TRANSPORT=http` |
| `READINESS_TIMEOUT` | `2s`, проверка соединения с БД |
| `HTTP_READ_TIMEOUT` | `5s` |
| `HTTP_READ_HEADER_TIMEOUT` | `5s` |
| `HTTP_WRITE_TIMEOUT` | `10s` |
| `HTTP_IDLE_TIMEOUT` | `60s` |
| `PUSH_REQUEST_TIMEOUT` | `1s`, deadline каждого SendPush |
| `BROKER_BROKERS` | Обязательные адреса Kafka через запятую |
| `BROKER_REQUEST_TIMEOUT` | `5s`, публикация |
| `COMMAND_PROCESS_TIMEOUT` | `15s`, обработка и commit |
| `CONSUMER_WORKERS` | `4`, ограничение параллелизма партиций |
| `CONSUMER_RETRY_BACKOFF` | `1s`, пауза после неподтверждённой доставки или commit |
| `TRIP_EVENTS_TOPIC` | `trip.events.v1` |
| `TRIP_COMMANDS_TOPIC` | `trip.commands.v1` |
| `TRIP_COMMANDS_DLQ_TOPIC` | `trip.commands.v1.dlq` |
| `CONSUMER_GROUP` | `trip-service` |

## Логи, метрики и трейсы

Логи пишутся в stdout через JSON-handler `slog`. Handler добавляет `service`, `trace_id` и `span_id` из контекста. У записей вне трейса идентификаторы пустые.

HTTP middleware выполняются в порядке Recover → Tracing → Logging → Metrics → роутер. При панике внутренние middleware записывают статус 500 при раскрутке стека, затем внешний Recover возвращает Problem Details. Контекст трейса сохраняется для записи паники. Тела запросов и ответов в логи не добавляются.

Метрики и трейсы экспортируются через OpenTelemetry по OTLP. Ресурс содержит `service.name=trip-service`, `service.namespace=tripgo`, `deployment.environment=local` и версию сборки.

Метрики работы 4: `rpc.server.duration`, `rpc.client.duration`, `messaging.publish.duration`, `tripgo.events.published`, `tripgo.commands.consumed`, `tripgo.consumer.lag`. RPC-коды различимы в логах и метках. Лаг собирается по committed offsets consumer-группы через Kafka admin API.

Сохранены HTTP-метрики, `db.client.operation.duration`, счётчики поездок, gauge активных поездок и метрики опроса координат. В `http.route` записывается шаблон маршрута. Счётчики успешных изменений увеличиваются после commit.

W3C TraceContext переносится через HTTP-заголовки, gRPC metadata и Kafka headers. Producer создаёт span `publish`, consumer продолжает его trace через span `consume`; запросы к БД входят в тот же trace. Интеграционный тест команд экспортирует пример такой цепочки в локальный collector.

## Остановка

По SIGINT или SIGTERM HTTP и gRPC перестают принимать запросы. Для gRPC вызывается `GracefulStop`, затем завершаются consumer, сканер и воркеры, закрываются клиенты и БД. Consumer дорабатывает текущую ограниченную пачку. При исчерпании `SHUTDOWN_TIMEOUT` сервис пишет ошибку и выходит принудительно.

## Проверки и сдача

```sh
make generate
make lint
make test
make test-integration
```

`make generate` генерирует OpenAPI, protobuf и gomock-моки. Сгенерированный код хранится в репозитории. `make test` запускает тесты с `-race -count=2` и проверяет суммарное покрытие домена и usecase не ниже 50%. `make test-integration` также использует `-race -count=2`. Интеграционным тестам нужны PostgreSQL и Kafka из `.env`; сначала выполните `make migrate`. Kafka-тест создаёт отдельные временные топики и группу, удаляет их после проверки и не отправляет сообщения в рабочие топики.

Тестами проверяются успех и доменные ошибки пяти gRPC-методов, nil и нулевые времена, формат события и ошибка публикации, корректная команда и дубль, DLQ до commit, отказ DLQ без commit, обработка следующего сообщения и связь publish/consume по trace context. Интеграционный тест использует отдельную consumer-группу и уникальные UUID.

Следующие скриншоты относятся к предыдущей работе:

![Трейс запроса в Jaeger](./jaeger.png)
![Список метрик в Grafana](./metrics.png)
