# RabbitLite

**RabbitLite** — лёгкая, высокопроизводительная обёртка над `RabbitMQ.Client` (v7.x) для .NET 8+, созданная для production-микросервисов. Библиотека изолирует сложность управления TCP-соединениями, пулингом каналов, топологией, сериализацией, graceful shutdown и распределённой трассировкой в чистых абстракциях с минимальным оверхедом.

---

## Ключевые особенности

- **Нулевой лишний оверхед**:
  - Ограниченный lock-free пул каналов (`RabbitChannelPool`) с включённым Publisher Confirms и синхронным fast-path (`ValueTask`).
  - Поддержка Source-Generated JSON (`AddJsonSerializerContext<T>`) для работы без рефлексии и лишних аллокаций (совместимо с Native AOT).
  - Работа с `ReadOnlyMemory<byte>` и `byte[]` напрямую без копирования и сериализации (`PublishRawAsync` и встроенный сериализатор `"raw"`).
- **Изоляция соединений Publisher и Consumer (`_pub` / `_sub`)**: отдельные TCP-соединения для публикации и потребления по умолчанию (`SeparatePublisherAndConsumerConnections = true`), исключающие взаимные блокировки при TCP Backpressure под пиковой нагрузкой.
- **HealthChecks из коробки**: готовый `RabbitMqHealthCheck` и методы `.AddRabbitMqHealthCheck(...)` для liveness/readiness-проб в Kubernetes.
- **Graceful Shutdown консьюмеров**: при остановке сервиса сначала выполняется `BasicCancelAsync(consumerTag)`, затем библиотека дожидается завершения уже взятых в обработку сообщений (в рамках `PrefetchCount` и таймаута), и только после этого закрывает канал.
- **Распределённая трассировка из коробки**: автоматическая генерация и сквозная передача `X-Trace-Id`, W3C `traceparent`/`tracestate`, `CorrelationId`, `RabbitTraceContext.CurrentTraceId` и публикация спанов в OpenTelemetry через `ActivitySource("RabbitLite")`.
- **Декларативная топология и DLX/DLQ**: автоматическое создание exchange, очередей, биндингов и Dead Letter Exchange (`{queue}.dlx` -> `{queue}.dlq`) при старте приложения.
- **Гибкая маршрутизация и публикация**: публикация по имени типа `typeof(T).Name`, по явному имени конфигурации маршрута, а также прямая отправка сырых `byte[]` в любой exchange/routingKey с переопределением любых AMQP-свойств через `PublishOptions`.

---

## Архитектура пакетов

Решение разделено на два проекта:

| Проект | Назначение |
| --- | --- |
| **`RabbitLite.Abstractions`** | Лёгкие контракты без зависимости от `RabbitMQ.Client`: `IMessagePublisher`, `PublishOptions`, `IMessageHandler<T>`, `MessageContext`, `IMessageSerializer`, `RabbitLiteHeaders`, `RabbitTraceContext`. Удобно подключать в доменные и application-слои. |
| **`RabbitLite`** | Основная реализация: менеджер соединений, пул каналов, инициализатор топологии, фоновые воркеры консьюмеров, сериализаторы (`"json"`, `"raw"`), трассировка, health checks и DI-расширения. |

---

## Быстрый старт

### 1. Конфигурация в `appsettings.json`

```json
{
  "RabbitMQ": {
    "SeparatePublisherAndConsumerConnections": true,
    "ChannelPoolSize": 32,
    "ConsumerShutdownTimeout": "00:00:05",
    "EnableTracing": true,
    "Connections": {
      "Default": {
        "HostName": "localhost",
        "Port": 5672,
        "VirtualHost": "/",
        "UserName": "guest",
        "Password": "guest",
        "AutomaticRecoveryEnabled": true,
        "TopologyRecoveryEnabled": true,
        "NetworkRecoveryInterval": "00:00:10"
      }
    },
    "Publishers": {
      "OrderCreatedEvent": {
        "Connection": "Default",
        "Exchange": "orders.events",
        "RoutingKey": "order.created"
      }
    },
    "Topology": {
      "Exchanges": {
        "orders.events": {
          "Connection": "Default",
          "Type": "topic",
          "Durable": true
        }
      },
      "Queues": {
        "payments.order-created.in": {
          "Connection": "Default",
          "PrefetchCount": 10,
          "EnableDeadLetter": true,
          "Bindings": [
            { "Exchange": "orders.events", "RoutingKey": "order.created" }
          ]
        }
      }
    }
  }
}
```

### 2. Модель сообщения и обработчик (`IMessageHandler<T>`)

```csharp
using RabbitLite.Abstractions.Consuming;

public sealed record OrderCreatedEvent(Guid OrderId, decimal Total);

public sealed class OrderCreatedHandler(ILogger<OrderCreatedHandler> logger)
    : IMessageHandler<OrderCreatedEvent>
{
    public Task HandleAsync(OrderCreatedEvent message, MessageContext context, CancellationToken ct)
    {
        logger.LogInformation(
            "Обработка заказа {OrderId}, MessageId={MessageId}, TraceId={TraceId}",
            message.OrderId,
            context.MessageId,
            context.TraceId);

        return Task.CompletedTask;
    }
}
```

### 3. Регистрация в `Program.cs`

```csharp
using RabbitLite.DependencyInjection;

var builder = WebApplication.CreateBuilder(args);

builder.Services
    .AddRabbitMq(builder.Configuration.GetSection("RabbitMQ"))
    .AddConsumer<OrderCreatedEvent, OrderCreatedHandler>("payments.order-created.in")
    .AddRabbitMqHealthCheck(tags: ["ready"]);

var app = builder.Build();

app.MapHealthChecks("/health");
app.Run();
```

### 4. Публикация сообщения

```csharp
using RabbitLite.Abstractions.Publishing;

public sealed class OrdersService(IMessagePublisher publisher)
{
    public Task CreateOrderAsync(Guid orderId, decimal total, CancellationToken ct)
    {
        var evt = new OrderCreatedEvent(orderId, total);
        return publisher.PublishAsync(evt, ct);
    }
}
```

---

## Полный справочник конфигурации

### `RabbitMqOptions` (корневая секция `RabbitMQ`)

| Свойство | Тип | По умолчанию | Описание |
| --- | --- | --- | --- |
| `Connections` | `Dictionary<string, ConnectionOptions>` | `{}` | Именованные подключения к брокерам RabbitMQ. |
| `Publishers` | `Dictionary<string, PublisherRouteOptions>` | `{}` | Именованные маршруты публикации (по имени типа или произвольному ключу). |
| `Topology` | `TopologyOptions` | `{}` | Описание exchange, очередей и биндингов, создаваемых при старте. |
| `ChannelPoolSize` | `int` | `32` | Максимальное число каналов в пуле на одно подключение паблишера. |
| `SeparatePublisherAndConsumerConnections` | `bool` | `true` | Открывает отдельные TCP-соединения (`_pub` и `_sub`) для публикации и потребления. |
| `ConsumerShutdownTimeout` | `TimeSpan` | `00:00:05` | Время ожидания завершения in-flight сообщений при остановке консьюмеров. |
| `EnableTracing` | `bool` | `true` | Включает автоматическую генерацию и проброс `TraceId` и W3C-заголовков. |

### `ConnectionOptions`

| Свойство | Тип | По умолчанию | Описание |
| --- | --- | --- | --- |
| `HostName` | `string` | `"localhost"` | Хост брокера RabbitMQ. |
| `Port` | `int` | `5672` | AMQP-порт. |
| `VirtualHost` | `string` | `"/"` | Виртуальный хост. |
| `UserName` | `string` | `"guest"` | Логин. |
| `Password` | `string` | `"guest"` | Пароль. |
| `AutomaticRecoveryEnabled` | `bool` | `true` | Автоматическое восстановление соединения после обрыва сети. |
| `TopologyRecoveryEnabled` | `bool` | `true` | Автоматическое восстановление exchange/queue/consumer после реконнекта. |
| `NetworkRecoveryInterval` | `TimeSpan` | `00:00:10` | Интервал между попытками переподключения. |
| `RequestedHeartbeat` | `TimeSpan?` | `null` | Интервал AMQP heartbeat (если нужно переопределить значение клиента по умолчанию). |
| `ClientProvidedName` | `string?` | `null` | Имя клиента в RabbitMQ Management UI (получает суффикс `_pub`/`_sub` при включённой изоляции). |

### `PublisherRouteOptions`

| Свойство | Тип | По умолчанию | Описание |
| --- | --- | --- | --- |
| `Connection` | `string` | `"Default"` | Ключ подключения из `Connections`. |
| `Exchange` | `string` | `""` | Целевой exchange (пустая строка — default exchange). |
| `RoutingKey` | `string` | `""` | Routing key по умолчанию для этого маршрута. |
| `Serializer` | `string` | `"json"` | Ключ зарегистрированного `IMessageSerializer` (`"json"`, `"raw"`, или кастомный). |
| `ContentType` | `string?` | `null` | Явный `content_type` (если `null`, берётся `serializer.ContentType`). |
| `Persistent` | `bool` | `true` | Сохранять ли сообщения на диск (`DeliveryMode = Persistent`). |
| `Mandatory` | `bool` | `false` | Флаг `mandatory` при публикации. |

### `TopologyOptions` (`Exchanges`, `Queues`, `Bindings`)

**`ExchangeOptions`**:
- `Connection` (`"Default"`), `Type` (`"topic"`), `Durable` (`true`), `AutoDelete` (`false`), `Arguments` (`Dictionary<string, object?>?`).

**`QueueOptions`**:
- `Connection` (`"Default"`), `Durable` (`true`), `Exclusive` (`false`), `AutoDelete` (`false`),
- `PrefetchCount` (`10`) — сколько неподтверждённых сообщений брокер может выдать консьюмеру одновременно,
- `ConsumerDispatchConcurrency` (`1`) — количество параллельных диспетчеров на одном канале консьюмера,
- `EnableDeadLetter` (`true`) — автоматическое создание `{queue}.dlx` и `{queue}.dlq`,
- `Serializer` (`"json"`) — ключ сериализатора для десериализации входящих сообщений,
- `ShutdownTimeout` (`TimeSpan?`) — переопределение `ConsumerShutdownTimeout` для конкретной очереди,
- `Arguments` (`Dictionary<string, object?>?`) — дополнительные аргументы очереди (например, `x-queue-type: "quorum"` или `x-max-priority`),
- `Bindings` (`List<BindingOptions>`) — список `{ "Exchange": "...", "RoutingKey": "..." }`.

<details>
<summary>Полный пример конфигурации нескольких кластеров, кастомных маршрутов и сериализаторов</summary>

```json
{
  "RabbitMQ": {
    "SeparatePublisherAndConsumerConnections": true,
    "ChannelPoolSize": 32,
    "ConsumerShutdownTimeout": "00:00:10",
    "EnableTracing": true,
    "Connections": {
      "Default": {
        "HostName": "rmq-main.loc",
        "Port": 5672,
        "VirtualHost": "/prod",
        "UserName": "orders_svc",
        "Password": "secret",
        "ClientProvidedName": "orders-service",
        "RequestedHeartbeat": "00:00:30"
      },
      "AnalyticsCluster": {
        "HostName": "rmq-analytics.loc",
        "Port": 5672,
        "UserName": "svc_user",
        "Password": "secret"
      }
    },
    "Publishers": {
      "OrderCreatedEvent": {
        "Connection": "Default",
        "Exchange": "orders.events",
        "RoutingKey": "order.created"
      },
      "VipOrderRoute": {
        "Connection": "Default",
        "Exchange": "orders.events",
        "RoutingKey": "order.vip",
        "Serializer": "json",
        "Persistent": true
      },
      "RawTelemetryRoute": {
        "Connection": "AnalyticsCluster",
        "Exchange": "telemetry.raw",
        "RoutingKey": "sensor.frame",
        "Serializer": "raw",
        "ContentType": "application/octet-stream",
        "Persistent": false
      }
    },
    "Topology": {
      "Exchanges": {
        "orders.events": { "Connection": "Default", "Type": "topic", "Durable": true },
        "telemetry.raw": { "Connection": "AnalyticsCluster", "Type": "topic", "Durable": true }
      },
      "Queues": {
        "payments.order-created.in": {
          "Connection": "Default",
          "PrefetchCount": 20,
          "ConsumerDispatchConcurrency": 4,
          "ShutdownTimeout": "00:00:15",
          "Bindings": [
            { "Exchange": "orders.events", "RoutingKey": "order.created" }
          ]
        },
        "analytics.telemetry.in": {
          "Connection": "AnalyticsCluster",
          "Serializer": "raw",
          "EnableDeadLetter": false,
          "Bindings": [
            { "Exchange": "telemetry.raw", "RoutingKey": "sensor.*" }
          ]
        }
      }
    }
  }
}
```

</details>

---

## Публикация сообщений (`IMessagePublisher`)

Интерфейс `IMessagePublisher` поддерживает несколько сценариев публикации:

### 1. Публикация по имени типа (`typeof(T).Name`)

Подходит для большинства доменных событий: ключ в секции `Publishers` совпадает с именем класса/рекорда:

```csharp
await publisher.PublishAsync(new OrderCreatedEvent(orderId, 1500m), ct);
```

### 2. Публикация по явному имени конфигурации маршрута

Когда один и тот же тип сообщения нужно отправить с разными настройками (другой exchange, routing key, подключение, сериализатор или `Persistent`):

```csharp
await publisher.PublishAsync("VipOrderRoute", orderEvent, ct);
```

### 3. Публикация сырых `byte[]` / `ReadOnlyMemory<byte>`

Когда payload уже сериализован заранее (например, проксирование бинарных фреймов, кэшированный буфер или внешний формат), сериализатор не вызывается:

```csharp
byte[] frame = GetBinaryFrame();

// 1) Через именованную конфигурацию из секции Publishers:
await publisher.PublishRawAsync("RawTelemetryRoute", frame, ct);

// 2) Напрямую в любой exchange и routingKey (без записи в Publishers):
await publisher.PublishRawAsync(
    exchange: "telemetry.raw",
    routingKey: "device.42",
    body: frame.AsMemory(),
    connectionName: "AnalyticsCluster",
    options: new PublishOptions { Persistent = false, ContentType = "application/x-custom" },
    ct: ct);
```

### 4. Переопределение параметров конкретного сообщения (`PublishOptions`)

Любой вызов `PublishAsync` и `PublishRawAsync` принимает `PublishOptions`:

```csharp
await publisher.PublishAsync("VipOrderRoute", orderEvent, new PublishOptions
{
    RoutingKey = "order.vip.eu",
    TraceId = customTraceId,
    CorrelationId = requestId,
    Expiration = "30000", // TTL сообщения 30 сек (в миллисекундах)
    Priority = 9,
    ReplyTo = "orders.replies",
    Headers = new Dictionary<string, object?>
    {
        ["x-tenant"] = "acme"
    }
}, ct);
```

---

## Потребление сообщений (`AddConsumer`)

Регистрация консьюмера привязывает обработчик `IMessageHandler<TMessage>` к конкретной очереди (создаётся отдельный DI-scope на каждое сообщение):

```csharp
builder.Services
    .AddRabbitMq(builder.Configuration.GetSection("RabbitMQ"))
    .AddConsumer<OrderCreatedEvent, OrderCreatedHandler>("payments.order-created.in")
    .AddConsumer<byte[], RawTelemetryHandler>("analytics.telemetry.in");
```

### Контекст сообщения (`MessageContext`)

В метод `HandleAsync` передаётся `MessageContext`:

```csharp
public sealed record MessageContext(
    string MessageId,
    string? CorrelationId,
    string RoutingKey,
    string Exchange,
    string TraceId = "",
    IReadOnlyDictionary<string, object?>? Headers = null,
    string? ContentType = null,
    DateTimeOffset? Timestamp = null);
```

### Ack / Nack и Dead Letter Queue (DLX / DLQ)

- Успешное завершение `HandleAsync` автоматически отправляет `BasicAckAsync`.
- При выбросе исключения ошибка логируется, фиксируется в `Activity`, и отправляется `BasicNackAsync(..., requeue: false)`. Если у очереди включено `EnableDeadLetter = true` (по умолчанию), брокер перемещает проблемное сообщение в `{queueName}.dlx` -> `{queueName}.dlq`.
- При таймауте graceful shutdown отменённые сообщения **не** отправляются в DLQ — при закрытии канала брокер автоматически возвращает их в очередь (`requeue`) для обработки другим инстансом.

### Параллельная обработка сообщений

- `PrefetchCount` управляет размером буфера сообщений на консьюмере.
- `ConsumerDispatchConcurrency > 1` включает конкурентную обработку нескольких сообщений внутри одного `RabbitConsumerWorker` (удобно для I/O-bound обработчиков; для максимального параллелизма ваш `THandler` не должен хранить разделяемое изменяемое состояние).

---

## Сериализация

1. **JSON по умолчанию (`"json"`)**:
   - Работает из коробки без дополнительной регистрации контекстов (использует `System.Text.Json`).
   - Для максимальной производительности и совместимости с Native AOT зарегистрируйте `JsonSerializerContext`:
     ```csharp
     [JsonSerializable(typeof(OrderCreatedEvent))]
     internal partial class AppJsonContext : JsonSerializerContext;

     // В Program.cs:
     builder.Services
         .AddRabbitMq(builder.Configuration.GetSection("RabbitMQ"))
         .AddJsonSerializerContext<AppJsonContext>();
     ```
2. **Сырые байты (`"raw"`)**:
   - Встроенный `RawMessageSerializer` поддерживает `byte[]`, `ReadOnlyMemory<byte>` (zero-copy) и `Memory<byte>`.
3. **Кастомный сериализатор (например, Protobuf)**:
   ```csharp
   public sealed class ProtobufMessageSerializer : IMessageSerializer
   {
       public string ContentType => "application/x-protobuf";
       public ReadOnlyMemory<byte> Serialize<T>(T message) => /* ... */;
       public T Deserialize<T>(ReadOnlyMemory<byte> body) => /* ... */;
   }

   builder.Services
       .AddRabbitMq(builder.Configuration.GetSection("RabbitMQ"))
       .AddSerializer<ProtobufMessageSerializer>("protobuf");
   ```

---

## Production-механизмы

### 1. Изоляция соединений Publisher и Consumer

При высокой нагрузке RabbitMQ применяет TCP Backpressure к перегруженному соединению паблишера (применяя `flow` control на весь сокет). Если консьюмер использует тот же TCP-сокет, он перестаёт получать новые сообщения и подтверждать уже обработанные — возникает взаимная блокировка.

В RabbitLite по умолчанию `SeparatePublisherAndConsumerConnections = true`:
- `RabbitConnectionManager` автоматически открывает два независимых TCP-соединения с суффиксами **`_pub`** и **`_sub`** (например, `Default_pub` и `Default_sub`).
- В RabbitMQ Management UI вы сразу видите, какое соединение относится к публикации, а какое к чтению.
- При необходимости экономии сокетов поведение отключается флагом `"SeparatePublisherAndConsumerConnections": false`.

### 2. HealthChecks из коробки

`RabbitMqHealthCheck` проверяет `IConnection.IsOpen` для всех активных подключений (включая обе ветки `_pub` и `_sub` при включённой изоляции). Если соединение ещё не открывалось лениво, health check инициирует подключение и проверяет доступность брокера.

```csharp
// Вариант 1: цепочкой на IServiceCollection
builder.Services
    .AddRabbitMq(builder.Configuration.GetSection("RabbitMQ"))
    .AddRabbitMqHealthCheck(name: "rabbitmq", tags: ["ready"]);

// Вариант 2: в составе общего AddHealthChecks()
builder.Services
    .AddHealthChecks()
    .AddRabbitMqHealthCheck(connectionName: "Default", tags: ["ready"]);
```

В `Program.cs` для Kubernetes readiness probe:

```csharp
app.MapHealthChecks("/health/ready", new HealthCheckOptions
{
    Predicate = check => check.Tags.Contains("ready")
});
```

### 3. Graceful Shutdown

При остановке приложения (`SIGTERM` / `StopAsync`) `RabbitConsumerWorker`:
1. Немедленно отправляет брокеру `BasicCancelAsync(consumerTag)` — новые сообщения перестают поступать на останавливаемый под.
2. Ожидает завершения всех уже полученных в память сообщений (до `QueueOptions.ShutdownTimeout ?? RabbitMqOptions.ConsumerShutdownTimeout`, по умолчанию 5 секунд), позволяя корректно выполнить `BasicAckAsync`.
3. Только после завершения (или истечения таймаута) закрывает и освобождает канал.

> **Важно**: убедитесь, что `HostOptions.ShutdownTimeout` (по умолчанию в .NET 30 секунд) больше или равен `ConsumerShutdownTimeout`. При необходимости увеличьте его:
> ```csharp
> builder.Services.Configure<HostOptions>(o => o.ShutdownTimeout = TimeSpan.FromSeconds(20));
> ```

### 4. Распределённая трассировка (Tracing)

При `EnableTracing = true` (по умолчанию) библиотека автоматически:

- **На стороне Publisher**:
  - Определяет `TraceId` по приоритету: `PublishOptions.TraceId` -> `Activity.Current?.TraceId` -> `RabbitTraceContext.CurrentTraceId` -> генерация нового W3C `ActivityTraceId`.
  - Записывает заголовки `X-Trace-Id` и W3C `traceparent` (и `tracestate` при наличии), а также заполняет `CorrelationId`.
  - Создаёт `Activity` с `ActivityKind.Producer` (если подключён слушатель).
- **На стороне Consumer**:
  - Извлекает `X-Trace-Id` / `traceparent` / `CorrelationId`, помещает значение в `MessageContext.TraceId` и устанавливает `RabbitTraceContext.CurrentTraceId` на время выполнения `HandleAsync`.
  - Если обработчик внутри себя публикует следующие события через `IMessagePublisher`, этот же `TraceId` автоматически наследуется дальше по цепочке сервисов без ручного пробрасывания параметров!
  - Создаёт `Activity` с `ActivityKind.Consumer`, связанную с родительским спаном.

Для интеграции с **OpenTelemetry**:

```csharp
using RabbitLite.Diagnostics;

builder.Services.AddOpenTelemetry()
    .WithTracing(tracing => tracing
        .AddSource(RabbitLiteDiagnostics.ActivitySourceName));
```

---

## Рекомендации по производительности

1. **Используйте `AddJsonSerializerContext<T>`**: исключает reflection-поиск метаданных типов в `System.Text.Json`.
2. **Используйте `PublishRawAsync` с `ReadOnlyMemory<byte>`** для пересылки готовых бинарных буферов.
3. **Настраивайте `ChannelPoolSize`** пропорционально пиковой конкурентности публикации (обычно достаточно `16–64`).
4. **Не отключайте `SeparatePublisherAndConsumerConnections`** в сервисах, которые одновременно активно публикуют и потребляют сообщения.
5. **Подбирайте `PrefetchCount` и `ConsumerShutdownTimeout` согласованно**: если обработчик занимает ~200 мс и `PrefetchCount = 50`, при `ConsumerDispatchConcurrency = 1` полное опустошение буфера займёт до 10 секунд — задайте соответствующий `ShutdownTimeout`.
