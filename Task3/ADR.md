# ADR-003: Решения уровня компонентов (C3) и кода (C4)

## Status

**Proposed** — 2026-05-07, автор: Черкасов Фёдор.

Связан с [Task2/ADR.md](../Task2/ADR.md) (контейнерная архитектура C2) и [Task1/ADR.md](../Task1/ADR.md) (выбор стратегии C1). Окончательное решение между Вариантами 1 и 2 — в [Task4/ADR.md](../Task4/ADR.md).

## Context and Problem Statement

После фиксации контейнерной архитектуры (Task 2) для каждого из двух вариантов (Build / Buy) необходимо пройти на уровень глубже:
1. **C3 (Component)** — внутренняя структура одного контейнера: компоненты, слои, паттерны.
2. **C4 (Code)** — модель ключевых классов / структур данных и их инвариантов.

Задание явно требует «диаграммы C3 и C4 для двух вариантов решений». При буквальном прочтении это означает компонентный и кодовый разрез **для каждого варианта**. Поскольку детально описать все ~10 микросервисов в каждом варианте нецелесообразно (документация выйдет за разумные рамки и потеряет фокус), нужно зафиксировать **scope and methodology**: какие сервисы выбираются как репрезентативные для каждого варианта и почему.

## Decision Drivers

1. **Репрезентативность** — выбранный сервис должен показывать самый характерный архитектурный паттерн варианта.
2. **Сложность** — детализируем тот сервис, который концентрирует наибольшую бизнес-сложность (там, где архитектурные решения важнее всего).
3. **Расширяемость** — выбор должен иллюстрировать, как добавляется новая функциональность без изменений ядра (Open-Closed на уровне компонентов).
4. **Экономия объёма** — остальные сервисы детализируются по тому же шаблону при инжиниринговой проработке; здесь — образец.

## Decision

### Scope of detailed C3/C4 documentation

| Вариант | Сервис в фокусе | C3 файл | C4 файл | Почему этот сервис |
|---|---|---|---|---|
| 1 (Build) | **Incident Service** | [c3-main-incident-service.puml](./c3-main-incident-service.puml) | [c4-main-incident-aggregate.puml](./c4-main-incident-aggregate.puml) | Концентрирует основную бизнес-сложность Build-варианта: жизненный цикл инцидентов, политика алертов, эскалация, SLA-таймеры. Это сервис, ради которого по сути и существует весь центр (NFR-02: ≤5с до оповещения). Демонстрирует hexagonal architecture + DDD aggregate с инвариантами. |
| 2 (Buy) | **IoT Event Router** | [c3-alternative-iot-router.puml](./c3-alternative-iot-router.puml) | [c4-alternative-translator.puml](./c4-alternative-translator.puml) | Концентрирует основную сложность Buy-варианта: интеграцию с managed cloud IoT провайдера. Это **Anti-Corruption Layer** в чистом виде — изолирует наш домен от model'и провайдера. Strategy + Registry для трансляции схем — демонстрирует расширяемость на новые типы событий без изменений ядра. |

### Архитектурные паттерны (общие для C3)

**Hexagonal architecture (Ports & Adapters)** — в обоих вариантах:
- Адаптеры входа: REST/gRPC controllers, Event consumers (Kafka subscribers).
- Application layer: UseCases (один use case = одна точка входа в бизнес-сценарий).
- Domain layer: Aggregates, Entities, Value Objects, Domain Services, Domain Events. Без зависимостей от инфраструктуры.
- Адаптеры выхода: Repositories, Event Publishers, External clients.
- Cross-cutting: Telemetry, Idempotency, Audit.

**DDD-блоки** — в Incident Service (В1):
- `Incident` aggregate root + `TimelineEntry` entity + `Severity`/`Status` enums + value objects.
- Инварианты: переходы статусов NEW→ACK→(ESC)*→RES→CLOSED; append-only timeline; optimistic locking по `version`.
- `IncidentOpened`, `IncidentAcknowledged`, `IncidentEscalated`, `IncidentResolved`, `IncidentClosed` — domain events для интеграции через Kafka.

**Anti-Corruption Layer (Strategy + Registry)** — в IoT Event Router (В2):
- `EventTranslator` interface (стратегия) + конкретные реализации (`VisionDetectionTranslator`, `IoTTelemetryTranslator`, `DeviceStatusTranslator`).
- `TranslatorRegistry` хранит маппинг `provider_event_type → translator`. Добавление нового типа = регистрация новой реализации, без изменений ядра (NFR-04).
- `FieldMapper` (utility) — JSONPath-маппинг полей провайдера в наш формат.
- `SchemaRegistry` — кэширование и валидация JSON Schema для входящих событий.

**Process Manager / Saga (после ревью добавлен в Incident Service C3)**:
- `Escalation Saga Orchestrator` управляет долгоживущими процессами эскалации, охватывающими `Incident` + `Notification` + `AlertPolicy`.
- State persisted в `saga_state` таблице (Postgres).
- Триггеры: domain events (IncidentOpened/Acknowledged/Resolved/Closed) + SLA Timer Worker.
- Изолирует логику эскалации от Incident aggregate (агрегат не знает про каналы оповещений и таймеры).

### Outbox-pattern (общий)

Все доменные события публикуются в Kafka через transactional outbox:
1. UseCase в одной транзакции записывает изменение в основную таблицу + INSERT в `outbox`.
2. Отдельный воркер `Outbox Publisher` читает `outbox` → публикует в Kafka → помечает `as_sent`.
3. Гарантия at-least-once. Effective exactly-once достигается через Idempotency Store на consumer-стороне (см. [Task2/ADR.md](../Task2/ADR.md), п. 6).

### Идемпотентность (общая)

`Idempotency Adapter` в каждом сервисе — обёртка над общим Idempotency Store (Redis Cluster, см. C2):
- Ключ: `{tenant_id}:{producer_id}:{message_id}` (для SaaS — Task5).
- TTL 24 часа (для биллинга — 7 дней).
- Применяется в Event Consumer и в Webhook Receiver.

## Что детализировано в Task3

- **Build (В1):** Incident Service — C3 + C4. Это образцовый сервис; остальные доменные сервисы (Animal & Herd, Feeding, Water, Census, Inventory, Vision) проектируются по тому же шаблону:
  - hexagonal layout
  - aggregate root с domain events
  - outbox-pattern для интеграции
  - idempotency через общий Redis-store
  - SLA timer / saga orchestrator там, где есть долгоживущие процессы

- **Buy (В2):** IoT Event Router — C3 + C4. Это образцовый интеграционный слой; для каждого нового типа провайдера (например, отдельный provider для камер) применяется тот же подход:
  - anti-corruption layer
  - strategy + registry для трансляторов
  - dedup через Redis
  - retry + DLQ для отказов

## Что НЕ детализировано (отложено на инжиниринговую проработку)

Следующие сервисы важны, но повторяют паттерны выше; их детальные C3/C4 относятся к фазе разработки, а не архитектурного дизайна:

| Сервис | Вариант | Пояснение |
|---|---|---|
| Animal & Herd | оба | стандартный CRUD-агрегат + domain events |
| Feeding & Watering | оба | aggregate + IoT-команды через Kafka publish |
| Water Treatment | оба | aggregate + threshold rules engine |
| Inventory & Demand | оба | aggregate + ML-pipeline (отдельный compound-сервис) |
| Notification | оба | Strategy для каналов (SMS/Push/Email) — повторяет паттерн из Payment Adapter в [Task5/c3-payment-adapter.puml](../Task5/c3-payment-adapter.puml) |
| Edge Sync Hub | В1 | stateless gRPC server + idempotency; отдельная компонентная диаграмма ценна, но логика тривиальная |

При необходимости C3 для них производятся за 1–2 часа каждый по тому же шаблону.

## Compromises

1. **Узкая выборка сервисов в C3/C4** = риск, что какой-то нюанс в других сервисах не будет замечен на ревью. Митигация: явная фиксация шаблона + чек-лист «что должно быть в C3 каждого сервиса» (адаптеры входа, UseCases, domain, repos, idempotency, telemetry, outbox-если-есть-domain-events).
2. **C4 (код) уровня даёт только модель агрегата и стратегии** — не показывает все типы и интерфейсы. Это намеренно: на C4 показывается то, где есть инварианты или паттерны; обычные DTO и repository interfaces не несут архитектурной информации.
3. **Saga orchestrator vs choreography** — выбран orchestrator для эскалации (длинный процесс с timeout, нужен явный state). Для простых интеграций (Animal moved → Census update) используется choreography через события — не требует отдельного компонента.

## References

- [c3-main-incident-service.puml](./c3-main-incident-service.puml) — C3 Incident Service (В1, Build).
- [c4-main-incident-aggregate.puml](./c4-main-incident-aggregate.puml) — C4 Incident aggregate (В1, Build).
- [c3-alternative-iot-router.puml](./c3-alternative-iot-router.puml) — C3 IoT Event Router (В2, Buy).
- [c4-alternative-translator.puml](./c4-alternative-translator.puml) — C4 Schema Translator + Strategy pattern (В2, Buy).
- [Task2/ADR.md](../Task2/ADR.md) — bounded contexts и контейнерная архитектура.
- [DDD Aggregates — Vaughn Vernon](https://kalele.io/papers/EffectiveAggregateDesign.pdf)
- [Hexagonal architecture — Alistair Cockburn](https://alistair.cockburn.us/hexagonal-architecture/)
- [Process Manager pattern — Microsoft](https://learn.microsoft.com/en-us/azure/architecture/patterns/saga-process-manager)
- [Anti-Corruption Layer — Eric Evans](https://martinfowler.com/bliki/AnticorruptionLayer.html)
