# Messaging Playground: RabbitMQ vs Kafka in .NET 10

A small, runnable ASP.NET Core 10 API that publishes **the same `OrderPlaced` event to both
RabbitMQ and Kafka** and then lets you observe, over HTTP, where the two brokers actually differ.

There is no UI on purpose. Every difference in this repo is something you can trigger with a
`curl` command and see in the response or in the logs.

```
POST /api/orders  ──►  OrderPlaced  ──►  RabbitMQ topic exchange  ──►  orders.billing
                                             │                          orders.shipping
                                             └─ routing key              orders.dead-letter
                  ──►  Kafka topic (3 partitions, keyed by customer)  ──►  consumer group
```

---

## TL;DR of the difference

| | RabbitMQ | Kafka |
|---|---|---|
| What it is | A message **broker** with routing | A distributed, retained **log** |
| Mental model | Smart broker, dumb consumer | Dumb broker, smart consumer |
| Unit of ordering | Queue | Partition |
| Acknowledging | `basic.ack` / `basic.nack` | Committing an offset |
| Delivery | Broker **pushes** (prefetch limits in flight) | Consumer **pulls** |
| After consumption | Message is gone | Record stays until retention expires |
| Replay | Not possible | Reset the offset, or use a new group |
| Fan-out | One queue per consumer, bound to an exchange | One consumer group per service |
| Routing / filtering | Exchanges and routing keys, in the broker | Not in the broker; consumers filter |
| Scaling consumers | Add consumers to the queue | Add group members; partitions cap parallelism |
| Sweet spot | Task queues, RPC, complex routing, per-message retries | Event streaming, event sourcing, replay, very high throughput |

The running API serves this list as JSON at `GET /api/comparison`, including when to pick which.

---

## What you need

- [.NET 10 SDK](https://dotnet.microsoft.com/download/dotnet/10.0) (the repo pins it in `global.json`)
- Docker (or any RabbitMQ 3.8+/4.x and Kafka 3.x+ you already run)

Nothing else. No cloud account, no paid service.

## Run it

```bash
# 1. Start both brokers (RabbitMQ 4 + single-node KRaft Kafka)
docker compose up -d

# 2. Run the API in Development so the OpenAPI document and the Scalar UI are exposed
dotnet run --project src/MessagingPlayground.Api
```

The API listens on `http://localhost:5080`.

| What | Where |
|---|---|
| Interactive API docs | http://localhost:5080/scalar/v1 |
| OpenAPI document | http://localhost:5080/openapi/v1.json |
| RabbitMQ management UI | http://localhost:15672 (`guest` / `guest`) |
| Readiness (both brokers) | http://localhost:5080/health/ready |

The API starts even if the brokers are down: publishing then answers `503` with a ProblemDetails
body, readiness reports which broker is missing, and the consumers keep retrying in the background.

---

## Endpoints

| Method | Route | What it shows |
|---|---|---|
| `POST` | `/api/orders` | Publishes one event to **both** brokers; the response reports where each put it |
| `POST` | `/api/rabbitmq/orders?routingKey=order.cancelled` | Exchange routing: `order.placed` reaches both queues, `order.cancelled` only billing. Any other key answers `400`, because nothing is bound to it |
| `GET` | `/api/rabbitmq/queues` | Ready messages and consumers per queue |
| `POST` | `/api/rabbitmq/queues/{queue}/peek?limit=10` | Destructive read: RabbitMQ has no replay |
| `POST` | `/api/kafka/orders` | Appends to the log; the response has partition and offset |
| `GET` | `/api/kafka/topic` | Partitions and their low/high watermarks |
| `GET` | `/api/kafka/consumers` | Group members, their partitions, and lag |
| `GET` | `/api/kafka/replay?limit=20` | Reads the log from the beginning with a throwaway group |
| `GET` | `/api/comparison` | The comparison table above, plus guidance |
| `GET` | `/health/live`, `/health/ready` | Liveness and broker-dependent readiness |

---

## Seven experiments that show the difference

### 1. One publish, two very different answers

```bash
curl -s -X POST http://localhost:5080/api/orders \
  -H 'content-type: application/json' \
  -d '{"customerId":"customer-42","amount":99.90,"currency":"EUR"}'
```

```json
{
  "order": { "orderId": "...", "customerId": "customer-42", "amount": 99.90, "currency": "EUR" },
  "published": [
    { "broker": "RabbitMQ", "published": true,
      "detail": "Exchange 'orders', routing key 'order.placed'. The broker routed copies to every matching queue." },
    { "broker": "Kafka", "published": true,
      "detail": "Topic 'orders.placed', partition 1, offset 0 (key 'customer-42'). The record stays in the log." }
  ]
}
```

RabbitMQ names a **routing key**, because the broker decides who receives it. Kafka names a
**partition and offset**, because the producer appended a record and the consumers will decide
where to read from.

### 2. The broker does the routing (RabbitMQ)

```bash
curl -s -X POST 'http://localhost:5080/api/rabbitmq/orders?routingKey=order.cancelled' \
  -H 'content-type: application/json' -d '{"customerId":"customer-42","amount":99.90}'
```

Watch the logs: `orders.billing` is bound with the wildcard `order.*` and sees it, `orders.shipping`
is bound to `order.placed` and never does. The producer knows nothing about either queue.

### 3. A message is delivered once, then it is gone (RabbitMQ)

```bash
curl -s -X POST http://localhost:5080/api/rabbitmq/orders -H 'content-type: application/json' \
  -d '{"customerId":"customer-7","amount":10}' > /dev/null
curl -s http://localhost:5080/api/rabbitmq/queues
curl -s -X POST http://localhost:5080/api/rabbitmq/queues/orders.billing/peek
```

The background consumers take the message immediately, so the queue is empty and `peek` returns
nothing. That is the point: RabbitMQ pushes and forgets. There is no offset to rewind.

### 4. Fan-out without routing (Kafka)

Two consumer instances run inside the API, both in the group `orders-processor`:

```bash
curl -s http://localhost:5080/api/kafka/consumers
```

You will see the three partitions split between `consumer-1` and `consumer-2`, plus the lag of each.
Right after start-up the group reports `PreparingRebalance` with empty assignments for a few seconds -
that is Kafka moving partitions around, not a bug. RabbitMQ achieved the same fan-out with two queues;
Kafka needs no extra queue, just another group. Add a third instance and Kafka rebalances instead of
duplicating deliveries.

### 5. Ordering is per key, not per topic (Kafka)

```bash
for i in 1 2 3 4 5; do
  curl -s -X POST http://localhost:5080/api/kafka/orders -H 'content-type: application/json' \
    -d "{\"customerId\":\"customer-42\",\"amount\":$i}" | jq -r '.published[0].detail'
done
```

Every record reports the **same partition**, because the customer id is the message key and Kafka
hashes keys to partitions. Change the customer and the partition changes. Per-customer order is
preserved; nothing is promised across partitions.

### 6. Replay exists only on one side

```bash
curl -s 'http://localhost:5080/api/kafka/replay?limit=20'
```

Every event you ever produced is still there and comes back, without disturbing the running group:
a new consumer group simply starts at offset 0. Run the same thing against RabbitMQ via `peek` and
you get whatever has not been consumed yet, then nothing - the messages were acknowledged and removed.

### 7. Failure handling is the broker's job on one side, yours on the other

The consumers show where the responsibility sits:

- RabbitMQ: `RabbitMqQueueConsumer` `nack`s a message it cannot deserialise with `requeue: false`,
  and the broker moves it to `orders.dead-letter`. Watch the counts in `/api/rabbitmq/queues`.
  The topology, not the application, owns the retry story. To provoke it, publish a body that is not
  JSON from the management UI (exchanges → `orders` → publish, routing key `order.placed`,
  payload `not json`): the billing and shipping consumers log the failure and the message appears
  in `orders.dead-letter`.
- Kafka: there is no dead letter queue and no redelivery. `KafkaConsumerService` logs the poison
  record and commits past it, because otherwise the partition would be stuck forever. Retry topics
  and dead letter topics are an application-level pattern there, not a broker feature.

---

## Configuration

Everything lives in `src/MessagingPlayground.Api/appsettings.json` and is bound to validated options
classes (`RabbitMqOptions`, `KafkaOptions`). A bad value fails at startup, not at the first publish.

| Setting | Meaning |
|---|---|
| `RabbitMq:HostName` `Port` `UserName` `Password` `VirtualHost` | AMQP connection |
| `RabbitMq:ExchangeName` | Topic exchange, default `orders` |
| `RabbitMq:PrefetchCount` | Unacknowledged messages per consumer, the only back-pressure knob |
| `Kafka:BootstrapServers` | Broker list, default `localhost:9092` |
| `Kafka:TopicName` | Topic, default `orders.placed` |
| `Kafka:Partitions` | Partitions for a newly created topic. They can be added later but never removed |
| `Kafka:ReplicationFactor` | `1` for the single node in `docker-compose.yml` |
| `Kafka:ConsumerGroup` | Group shared by the consumers |
| `Kafka:ConsumerInstances` | How many consumers the API starts, to show partition sharing |

Owner secrets belong in user secrets or environment variables
(`RabbitMq__Password=...`), never in `appsettings.json`.

---

## Project layout

```
MessagingPlayground.slnx
Directory.Build.props          # nullable, warnings as errors, deterministic builds
Directory.Packages.props       # central package management
docker-compose.yml             # RabbitMQ 4 + Kafka 3.9 (KRaft, no ZooKeeper)
src/MessagingPlayground.Api/
├── Program.cs                 # options validation, DI, health checks, endpoint mapping
├── Contracts/                 # OrderPlaced, requests, responses, source-generated JSON
├── RabbitMq/
│   ├── RabbitMqConnection.cs  # one shared AMQP connection, topology declared once
│   ├── RabbitMqPublisher.cs   # publish to an exchange with a routing key
│   ├── RabbitMqQueueConsumer.cs  # push consumer, manual ack, nack -> dead letter
│   ├── BillingQueueConsumer.cs / ShippingQueueConsumer.cs
│   ├── RabbitMqTopology.cs    # exchanges, queues, bindings
│   └── RabbitMqInspector.cs   # queue depths, destructive peek
├── Kafka/
│   ├── KafkaProducer.cs       # acks=all, idempotent, keyed by customer
│   ├── KafkaTopicInitializer.cs
│   ├── KafkaConsumerService.cs  # pull loop, manual commit
│   └── KafkaInspector.cs      # partitions, watermarks, group members, replay
├── Endpoints/                 # one file per area, typed results
├── Comparison/                # the comparison served by /api/comparison
└── Health/                    # JSON health report writer
```

## Design decisions worth knowing

- **The two brokers are not hidden behind one `IMessageBus`.** A shared abstraction would have to
  reduce both to "send a message", which is exactly the part they have in common and the least
  interesting. The sample keeps two idiomatic implementations side by side and shares only the
  `OrderPlaced` contract.
- **Push versus pull is visible in the code.** `RabbitMqQueueConsumer` subscribes and waits;
  `KafkaConsumerService` polls in a loop and commits offsets. That difference drives almost
  everything else in the table.
- **Manual acknowledgement / manual commit** everywhere, so a failure is not silently acknowledged.
- **Dead letter exchange** for RabbitMQ, because it is a broker feature; explicit skip-and-log for
  Kafka, because the equivalent is not. The queues also pin `x-dead-letter-routing-key`: without it
  the broker keeps the original routing key, the direct dead letter exchange has no binding for it,
  and the nacked message would vanish instead of landing in `orders.dead-letter`.
- **The publisher and consumers are separate paths** joined only by the broker, so you can stop one
  and watch the other buffer work.
- **Graceful degradation:** options are validated at startup, broker failures become `503`
  ProblemDetails through a single `IExceptionHandler`, `/health/live` ignores the brokers while
  `/health/ready` requires them.
- **The Kafka topic is created explicitly** by `KafkaTopicInitializer`, which retries until the
  broker answers; auto-creation is off in `docker-compose.yml` so the partition count is the one you
  configured, not the broker default.
- **Source-generated JSON** (`MessagingJsonContext`) so neither broker path falls back to reflection.
- **`TimeProvider` and `CancellationToken`** are injected, so the code is testable and cancelable.

## Deliberate omissions

This is a teaching sample, not a template for production. It has, on purpose:

- no authentication, persistence or tests; the CI workflow builds with warnings as errors and smoke-tests the two broker paths, nothing more;
- no transactional outbox - a publish and a database write would still need one;
- no publisher confirms on RabbitMQ and no exactly-once processing on Kafka;
- single-node brokers, plaintext connections and the default `guest` account;
- no OpenTelemetry tracing across the broker hop, which is the first thing to add next.

## License

MIT, see [LICENSE](LICENSE).
