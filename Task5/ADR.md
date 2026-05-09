# ADR-004: Эволюция MVP в мультитенантную SaaS-платформу

## Status

**Proposed** — 2026-05-07 (обновлено по архитектурному ревью; добавлены разделы 5 Migration Plan и 6 Operational Design), автор: Черкасов Фёдор.

Базируется на финальном выборе из [Task4/ADR.md](../Task4/ADR.md): **Вариант 1 (Build, своя гибридная платформа)**. Все архитектурные решения этого ADR строятся поверх контейнерной архитектуры [Task2/c2-main.puml](../Task2/c2-main.puml).

## Context and Problem Statement

После успешного внедрения MVP на собственных фермах компания планирует **вывести решение как коммерческую SaaS-платформу** для других агрохолдингов. Это требует переосмысления как технической, так и бизнес-архитектуры:

- **Технически**: MVP проектировался под одного «владельца» (наш агрохолдинг). SaaS требует мультитенантности: tenant как first-class концепт во всём стеке.
- **Коммерчески**: появляются новые сервисы — биллинг, тарификация, интеграция с платёжными системами, ЭДО, dev-портал.
- **Стратегически**: фокус на скорости онбординга и self-service; бизнес-цель — стать поставщиком технологии, а не только её внутренним пользователем.

Требования к SaaS из задания:
- ✅ Полная изоляция данных между клиентами
- ✅ Гибкая система подписок с разными тарифными планами
- ✅ API для интеграции с системами клиентов (включая dev-портал)
- ✅ Self-service панель управления аккаунтом (без выделенного интерфейса админа платформы — но мы добавим консоль глобального админа для наших операторов)
- ✅ Горизонтальная масштабируемость по числу клиентов
- ✅ Метрики использования для аналитики и биллинга
- ✅ Российские платёжные системы (ЮKassa, СБП, CloudPayments)
- ✅ Документация и API для самостоятельной интеграции

Бизнес-цели:
1. Новый источник регулярного дохода
2. Меньше TCO для клиентов (cloud-модель)
3. Быстрый выход на рынок и масштабирование
4. Сбор данных для ML-моделей (с opt-in согласием тенантов)

## Архитектурные решения

ADR разделён на четыре блока, соответствующих задачам из задания.

---

## 1. Мультитенантная архитектура: изоляция данных

### Сравниваемые варианты изоляции

| Вариант | Описание | Диаграмма |
|---|---|---|
| **A. Schema-per-Tenant** | Один shared PostgreSQL cluster, отдельная схема на тенанта. `search_path` + Row-Level Security (RLS) | [c2-isolation-schema.puml](./c2-isolation-schema.puml) |
| **B. Database-per-Tenant** | Один shared PostgreSQL instance, отдельная БД на тенанта. Routing через connection registry | [c2-isolation-database.puml](./c2-isolation-database.puml) |
| **C. Instance-per-Tenant** | Полностью отдельный PostgreSQL instance на тенанта. Поддержка BYO-cloud | [c2-isolation-instance.puml](./c2-isolation-instance.puml) |

### Критерии сравнения

| Критерий | Вес | A (Schema) | B (Database) | C (Instance) |
|---|:-:|:-:|:-:|:-:|
| Сила изоляции (compliance) | 20% | 3 | 4 | 5 |
| OPEX на тенанта | 20% | 5 | 4 | 2 |
| Скорость онбординга | 15% | 5 | 4 | 2 |
| Сложность migrations | 10% | 4 | 3 | 2 |
| Per-tenant backup/restore | 10% | 2 | 5 | 5 |
| Cross-tenant аналитика (для ML) | 10% | 5 | 3 | 2 |
| Защита от noisy-neighbor | 10% | 2 | 3 | 5 |
| Возможность on-premise / BYO-cloud | 5% | 1 | 2 | 5 |
| **Итог (взвешенный)** | 100% | **3.65** | **3.75** | **3.40** |

Разрывы по сценариям небольшие. Один-единственный вариант плох ни для какого случая, поэтому **выбрана гибридная стратегия**.

### Рекомендуемое решение: гибридная стратегия по тарифам

| Тариф клиента | Стратегия изоляции | Обоснование |
|---|---|---|
| **Free Trial / Starter** (до 3 ферм) | A. Schema-per-Tenant | Низкая стоимость, быстрый онбординг (секунды), достаточная изоляция через RLS |
| **Pro** (до 30 ферм) | A. Schema-per-Tenant | То же. При росте — миграция на B по запросу клиента |
| **Business** (до 100 ферм) | B. Database-per-Tenant | Сильнее изоляция, per-tenant backup, проще управлять размером |
| **Enterprise / On-premise** (без лимитов) | C. Instance-per-Tenant | Полная изоляция, BYO-cloud, выбор региона, отдельные SLA и maintenance windows |

### Tenant context: технические требования

Во всех трёх вариантах:
1. **Tenant resolver middleware** — общая Go-библиотека во всех доменных сервисах. Извлекает `tenant_id` из JWT (claim) или из `X-Tenant-ID` header.
2. **Tenant context propagation** — `tenant_id` пробрасывается через все слои: HTTP headers, gRPC metadata, Kafka message headers, Postgres session settings (`SET app.tenant_id = ...`).
3. **Defense-in-depth** для Schema-per-Tenant: `search_path` + RLS-политики (`USING (tenant_id = current_setting('app.tenant_id'))`).
4. **Tenant-aware Kafka**: топики с префиксом `tenant_<id>.*` ИЛИ единый топик с partitioning ключом `(tenant_id, farm_id)`. Решение зависит от числа тенантов; на старте — единые топики с partitioning.
5. **Tenant-aware Object Storage**: bucket-per-tenant (или префикс-per-tenant) в MinIO/S3.

### Compromises и Risks (мультитенантности)

- **Risk**: ошибка в tenant resolver = утечка данных между тенантами → **митигация**: RLS как defense-in-depth + ежедневные тесты cross-tenant access на staging + audit-log запросов к чужим tenant_id.
- **Compromise**: cross-tenant аналитика для общего ML затруднена в варианте C → используем **DWH ETL** (`svc_dwh_etl` в [c2-tobe-saas.puml](./c2-tobe-saas.puml)), который перегоняет обезличенные данные в общий ClickHouse DWH (только при opt-in согласии тенанта).
- **Risk**: миграция тенанта между стратегиями (например, Schema → Database при росте) — болезненная операция → **митигация**: типовой runbook в п. 6.3, окно read-only 5–15 мин для Pro/Business; для Enterprise — без downtime через Debezium logical replication (отдельный roadmap).

---

## 2. Биллинг и монетизация

### Контейнерная картина SaaS Control Plane

См. блок «SaaS Control Plane» в [c2-tobe-saas.puml](./c2-tobe-saas.puml). Сервисы биллинга:

| Сервис | Назначение | Технологии |
|---|---|---|
| **Tariff Service** | Каталог тарифов (Free Trial / Starter / Pro / Business / Enterprise). Лимиты (число ферм, устройств, событий, GB видеоархива, retention). Цены | Go + PostgreSQL |
| **Subscription Service** | Подписки тенантов: state machine `trial → active → past_due → canceled`. Пролонгация. Договоры | Go + PostgreSQL |
| **Usage Metering Service** | Подписан на Kafka, считает потребление per tenant per metric: `events_processed`, `devices_connected`, `videoarchive_gb`, `api_calls` | Go + ClickHouse |
| **Billing Service** | Расчёт счетов: `usage × тариф + прорейт + скидки + НДС`. Cron raз в месяц | Go + PostgreSQL |
| **Payment Gateway Adapter** | Adapter pattern (Strategy): `ЮKassa` (default), `СБП`, `CloudPayments` (fallback). Webhooks для входящих платежей. Рекуррентные списания | Go |
| **Invoice & EDO Service** | Формирование счетов-фактур, актов выполненных работ. Отправка в **Контур.Диадок** для российской бухгалтерии | Go + PDF generator |

### Тарифные планы (стартовый каталог)

| Тариф | Лимиты | Цена (порядок) | Изоляция данных |
|---|---|---|---|
| **Free Trial** | 1 ферма, 14 дней | 0 ₽ | Schema |
| **Starter** | до 3 ферм, до 30 устройств, базовая CV | от 30 000 ₽/мес | Schema |
| **Pro** | до 30 ферм, неограниченные устройства, кастомные ML-модели | от 200 000 ₽/мес | Schema (опционально DB) |
| **Business** | до 100 ферм, расширенные SLA, white-label-возможности | от 800 000 ₽/мес | Database |
| **Enterprise** | unlimited, on-premise / BYO cloud, выделенные SLA, индивидуальные ML | договорная | Instance / on-premise |

### Российские платёжные системы — обоснование выбора

**Основной**: **ЮKassa (Yandex.Касса)**.
- **Преимущества**: широкая палитра методов (карты Visa/Mir, Сбер, СБП, Apple/Google Pay через альтернативы, B2B-счета); REST API + webhooks; рекуррентные списания; российский провайдер (соответствие ФЗ-152, ФЗ-54).
- **Ограничения**: процент эквайринга ~2–3%; некоторые B2B-схемы требуют отдельного подключения.
- **Компромисс**: используем как default; для крупных B2B-клиентов (Business / Enterprise) — оплата по счёту через банк (СБП-B2B).

**Резерв**: **CloudPayments**.
- **Преимущества**: альтернативный российский эквайринг; pre-approved tokens; международные карты.
- **Ограничения**: меньше методов, чем у ЮKassa.
- **Компромисс**: failover при недоступности ЮKassa.

**B2B**: **СБП (Система Быстрых Платежей) через банк-эквайер**.
- **Преимущества**: низкие комиссии (0.4–0.7%); прямые B2B-переводы; QR-коды; российский стандарт.
- **Ограничения**: менее автоматизированы рекуррентные платежи на старте.
- **Компромисс**: для разовых счетов и B2B; рекуррентные — через ЮKassa.

**ЭДО для счетов-фактур и актов**: **Контур.Диадок**.
- **Преимущества**: де-факто стандарт ЭДО в РФ; роуминг с большинством бухгалтерий клиентов; интеграция через REST API.
- **Альтернатива**: СБИС — для клиентов на СБИС-роуминге.
- **Компромисс**: на старте — Диадок, потом — мульти-роуминг через abstraction layer.

### Метеринг и анти-абуз

- **Что считаем**: события CV-детекции, минуты обработанного видео, число активных устройств, число API-вызовов, GB хранения видеоархива.
- **Как считаем**: Usage Metering Service подписан на Kafka, инкрементирует счётчики per `(tenant_id, metric, hour)` в ClickHouse. Раз в час агрегирует в `daily_usage`.
- **Anti-abuse**: rate-limiting per tenant per tariff на уровне API Gateway; soft-quotas (warning) и hard-quotas (suspension) в Subscription Service.

### Compromises и Risks (биллинга)

- **Risk**: расхождение между тем, что насчитал Metering, и тем, что увидел тенант → **митигация**: публичный per-tenant дашборд использования в self-service портале + audit-log с возможностью «спорных операций».
- **Compromise**: мы **не пишем свой acquiring**, потому что это требует лицензии ЦБ РФ → используем агрегаторов.
- **Risk**: PCI-DSS compliance при хранении данных карт → **митигация**: токенизация на стороне ЮKassa/CloudPayments, мы храним только tokenized references.
- **Risk**: курсы / тарифы провайдеров эквайринга меняются → **митигация**: adapter-pattern скрывает провайдера, можем переключаться без изменения биллинг-логики.

---

## 3. API для клиентов и Dev-портал

### Public API

- **Style**: REST + OpenAPI 3.1 (default), gRPC по запросу для high-throughput клиентов.
- **AuthN**: OAuth2 `client_credentials` flow для server-to-server интеграций; PKCE-flow для мобильных приложений тенанта.
- **AuthZ**: RBAC на уровне роли + обязательная проверка scope `tenant:<id>` (клиент НЕ может обратиться к данным чужого тенанта).
- **Versioning**: `/v1/`, `/v2/` в URL; deprecation policy — 12 месяцев на removal.
- **Rate-limiting**: per tenant per tariff (например, Pro = 1000 RPS, Enterprise = 10000 RPS).
- **Webhooks**: push-уведомления о событиях (`incident.opened`, `animal.health_changed`, `water.alert`, `census.deviation`). Подписки настраиваются через self-service. Подпись HMAC в заголовке.

### Scope доступного функционала через API

| Группа | Эндпоинты (примеры) | Доступ |
|---|---|---|
| **Animals & Herds** | `GET /v1/animals`, `POST /v1/animals`, `GET /v1/herds/{id}/movements` | Read+Write |
| **Incidents & Alerts** | `GET /v1/incidents`, `POST /v1/incidents/{id}/acknowledge`, `POST /v1/alert-policies` | Read+Write |
| **Devices** | `GET /v1/devices`, `POST /v1/devices/{id}/commands` | Read+Write |
| **Feeding** | `GET /v1/feeding-rules`, `POST /v1/feeding-rules` | Read+Write |
| **Water Quality** | `GET /v1/water-readings`, `GET /v1/water-alerts` | Read |
| **Census** | `GET /v1/census/snapshots` | Read |
| **Reports** | `GET /v1/reports/kpi` | Read |
| **Webhooks** | `POST /v1/webhooks`, `DELETE /v1/webhooks/{id}` | Manage |
| **Account/Billing** | `GET /v1/account`, `GET /v1/usage`, `GET /v1/invoices` | Read |
| **Admin (внутренние)** | `*` под scope `saas:admin` | Только SaaS-оператор |

**Что НЕ доступно через API**:
- Конфигурация инфраструктуры (Kubernetes, БД, Kafka).
- Прямое чтение чужих tenant_id.
- Прямой доступ к ML-моделям (только их применение к данным).
- Управление другими тенантами.

### Dev-портал

**Технология**: Backstage (Spotify, open-source) или Stoplight Elements. Решение: **Backstage** — даёт расширяемость для будущих внутренних use-cases (catalog of services, tech docs, golden paths).

**Содержание**:
1. **Документация API**: OpenAPI 3.1, генерируется автоматически из аннотаций кода (Go: `swaggo/swag`; Python: `pydantic + fastapi`).
2. **SDK**: Go, Python, JavaScript/TypeScript — генерируются из OpenAPI через `openapi-generator-cli`. Публикуются в npm/pypi/Go modules.
3. **Sandbox**: песочница с тестовым тенантом, где разработчик клиента может сделать API-вызовы без риска.
4. **Tutorials и Quickstart**: типовые сценарии интеграции (получение событий через webhook, подписка на инциденты, экспорт сводных KPI).
5. **API Key Management**: генерация / отзыв ключей через self-service портал.
6. **Changelog и Migration guides**: версионирование изменений API, гайды миграций между мажорными версиями.
7. **Status Page**: текущее состояние SaaS, инциденты, плановые работы.

### Compromises и Risks (API + Dev-портал)

- **Compromise**: REST как default — проще для клиентов; gRPC только для тех, кому нужен высокий throughput.
- **Risk**: «выстрел в ногу» через webhook (клиент кладёт свой эндпоинт) → **митигация**: ретраи с экспоненциальным бэкоффом, dead-letter после N неудач, явный health-check.
- **Risk**: API Quota exhaustion одного клиента DDoS-ит платформу → **митигация**: per-tenant rate-limit, circuit breakers в API Gateway.
- **Compromise**: на старте Dev-портал — статический Backstage; кастомные виджеты — после стабилизации.

---

## 4. Финальная архитектура To-Be

### C1 (контекст)

[c1-tobe-saas.puml](./c1-tobe-saas.puml) — ключевые отличия от MVP-контекста ([Task1/c1-main.puml](../Task1/c1-main.puml)):

| Что добавилось | Зачем |
|---|---|
| **Тенант как first-class концепт** | Клиенты — отдельные агрохолдинги |
| **Self-Service Portal** для админа тенанта | Управление подпиской и аккаунтом |
| **Developer Portal** | Onboarding разработчиков клиентов |
| **SaaS Admin Console** для нашего оператора | Глобальное управление платформой |
| **Внешние платёжные системы**: ЮKassa, СБП, CloudPayments | Монетизация |
| **ЭДО (Контур.Диадок)** | Российская бухгалтерия |
| **Federation с корп. SSO клиента** | Бесшовный вход их сотрудников |
| **DWH-team роль** | Использование обезличенных данных для ML |
| **Tenant-aware ERP / BI клиента** | Интеграция в инфраструктуру клиента |

### C2 (контейнеры)

[c2-tobe-saas.puml](./c2-tobe-saas.puml) — финальная контейнерная архитектура:
- Все доменные сервисы из [Task2/c2-main.puml](../Task2/c2-main.puml) сохранены, но стали **tenant-aware**.
- Добавлен блок **SaaS Control Plane** (8 новых сервисов: Tenant Mgmt, Tariff, Subscription, Metering, Billing, Payment Adapter, Invoice/EDO, Provisioning).
- Добавлены **3 новых UI**: Self-Service Portal, SaaS Admin Console, Developer Portal.
- Хранилища: гибридная стратегия изоляции (Schema/Database/Instance в зависимости от тарифа); добавлен DWH для обезличенных данных.

### Пример интеграции: Агрохолдинг X как клиент SaaS

[c2-integration-example.puml](./c2-integration-example.puml) — конкретный сценарий:
- Агрохолдинг X (наша компания) переходит в роль **тенанта** SaaS-платформы.
- 12 ферм X → edge-агенты подключаются к SaaS Edge Sync Hub через mTLS gRPC.
- Корпоративный Keycloak X → federation через OIDC с `realm 'agrohold-x'` в SaaS IdP.
- ERP (1С) X → подписка на webhooks от SaaS + регулярный pull через REST API.
- BI (Yandex DataLens) X → Prometheus federation с фильтром `tenant=agrohold-x`.
- Биллинг: тариф Pro, рекуррентное списание через ЮKassa, СФ через Контур.Диадок.

#### Сценарий онбординга

1. Админ X регистрируется в Self-Service, выбирает тариф Pro.
2. **Tenant Provisioning Service** создаёт:
   - Realm `agrohold-x` в Keycloak
   - Schema `tenant_agrohold_x` в PostgreSQL
   - Bucket в MinIO
   - mTLS-сертификаты для edge-агентов (один корневой + индивидуальные для ферм)
   - Квоты согласно тарифу
3. Админ X настраивает federation своего Keycloak → SaaS realm.
4. На фермах X запускается edge-агент с предустановленным сертификатом → автоматически подключается к Edge Sync Hub.
5. Админ X добавляет webhooks (ERP интеграция) и API-ключи через Self-Service.
6. Trial 14 дней → автопереход на Pro → первый счёт через ЮKassa.

---

## 5. Migration Plan from MVP to SaaS

Все доменные сервисы Task2/c2-main.puml спроектированы под одного владельца. Переход на мультитенантность — самая длительная и рискованная часть эволюции в SaaS. Игнорирование этого плана = «вечный переходный период», когда каждое новое требование тенантности упирается в legacy-код.

**Принцип миграции:** инкрементально, без green-field-переписывания, через 5 последовательных фаз. На каждой фазе MVP остаётся работоспособным, АгроТех Х получает новые возможности первым (как dogfooding-тенант с `tenant_id = 1`).

### Phase 0 — Tenant Foundation (2 спринта)

Цель: ввести `tenant_id` как first-class концепт в инфраструктуру и схемы БД, **без поведенческих изменений** (один тенант = АгроТех Х).

- **БД**: ALTER TABLE для всех таблиц доменных сервисов: добавить `tenant_id UUID NOT NULL DEFAULT '00000000-0000-0000-0000-000000000001'`. Composite index `(tenant_id, <existing PK>)`. RLS-политики `USING (tenant_id = current_setting('app.tenant_id'))` без enforce (`FORCE ROW LEVEL SECURITY` отключено для backfill-окна).
- **Backfill**: данные АгроТех Х получают `tenant_id = 1`, фиксируется в схеме `tenant_resolver.tenants`.
- **Kafka**: ввести message header `x-tenant-id`. Топики остаются прежними; partitioning ключ меняется с `farm_id` на `(tenant_id, farm_id)` через миграционный re-partition.
- **Tenant resolver middleware**: общая Go-библиотека, плагин в API Gateway. Извлекает `tenant_id` из JWT claim или `X-Tenant-ID`.
- **Edge Sync Hub**: добавить `tenant_id` в gRPC metadata. mTLS-сертификаты edge-агентов получают subject CN `farm:<farm_id>:<tenant_id>`.
- **Acceptance**: все запросы к БД проходят через session var; запрос без tenant_id отвергается; e2e-тест: создаётся тестовый тенант, его данные не видны АгроТех Х.

### Phase 1 — Self-Service MVP (2–3 спринта)

Цель: внешний клиент может зарегистрироваться, создать тенанта, подключить ферму. **Без биллинга** — все тарифы условно бесплатны, лимиты только soft.

- **Tenant Provisioning Service**: создаёт realm в Keycloak, schema в PG, bucket в MinIO, выпускает корневой сертификат для edge.
- **Self-Service Portal (минимальный)**: регистрация → создание тенанта → выпуск API-ключа → инструкция по подключению edge-агента.
- **Tariff Service / Subscription Service**: каталог тарифов и state machine `trial → active → canceled`, **но без расчётов и платежей**.
- **SaaS Admin Console**: глобальный список тенантов, ручное переключение тарифа, ручное приостановление аккаунта.
- **Acceptance**: пилотный клиент может за 30 минут подключить ферму с одним edge-агентом без участия наших инженеров.

### Phase 2 — Billing GA (2–3 спринта)

Цель: монетизация. ЮKassa как основной канал, ежемесячный биллинг, ЭДО.

- **Usage Metering Service**: подписка на Kafka, агрегация в ClickHouse (per-hour) + flush в `usage_ledger` (Postgres, transactional, см. п. 6).
- **Billing Service**: cron 1-го числа месяца → расчёт счёта на основе ledger → вызов Payment Gateway Adapter.
- **Payment Gateway Adapter**: ЮKassa SDK, рекуррентные подписки, webhook receiver с HMAC-валидацией.
- **Invoice & EDO Service**: генерация PDF + отправка в Контур.Диадок.
- **Quotas**: hard-stop при просрочке оплаты `past_due > 14 days` → suspend tenant.
- **Acceptance**: реальный платёж через ЮKassa проходит end-to-end. Первый внешний клиент уходит в Pro и платит автоматически.

### Phase 3 — Public API & Dev-Portal (2 спринта)

Цель: разработчики тенанта могут интегрировать SaaS со своими системами.

- **Public API**: REST + OpenAPI 3.1 spec, генерация из аннотаций кода, deprecation policy.
- **Webhooks**: подписка через self-service, HMAC-подписи, retry + DLQ.
- **Dev-Portal на Backstage**: каталог API, SDK (Go/Python/JS) через openapi-generator-cli, sandbox-тенант, status page.
- **Acceptance**: внешний разработчик за 1 рабочий день делает интеграцию (получает события через webhook + читает KPI через REST) только по документации Dev-портала.

### Phase 4 — Enterprise tier (2–3 спринта)

Цель: support тарифов Business / Enterprise — Database-per-Tenant, Instance-per-Tenant, multi-region, BYO-cloud.

- **Tenant Connection Router**: routing tenant → DB connection. Routing Table в Redis с PG-fallback.
- **Tenant Endpoint Router**: routing tenant → отдельный PG instance / отдельный region.
- **Migration tooling**: типовой runbook для миграции Schema → Database → Instance (см. раздел 6).
- **Multi-region** (опционально): SaaS Control Plane глобальный, Domain Services per-region.
- **Acceptance**: первый Enterprise-клиент развёрнут на dedicated instance в выбранном им регионе; миграция Pro→Business для существующего клиента отрабатывает по runbook.

### Зависимости между фазами

```
Phase 0  →  Phase 1  →  Phase 2  →  Phase 3  →  Phase 4
(foundation)  (self-service)  (billing)  (api/dev-portal)  (enterprise)
```

Phase 0 — критическая. Все последующие фазы упрутся в legacy без неё. Никакая параллелизация невозможна.
Phase 1 и Phase 2 могут пересекаться на 1 спринт (Subscription без биллинга → с биллингом).
Phase 3 и Phase 4 — независимы, можно делать в любом порядке после Phase 2.

---

## 6. Operational Design (cross-cutting)

### 6.1 DWH Separation & Consent (ФЗ-152, конфликт с АгроТех Х)

**Проблема.** АгроТех Х — одновременно владелец платформы и тенант. Если данные АгроТех Х попадут в shared DWH zone «для обучения общих ML-моделей», конкуренты-клиенты получат через эти модели косвенный доступ к данным фактическим конкурента (паттерны кормления, эффективность ферм). Это нарушает принцип равноправия тенантов и создаёт правовые риски (ст. 9 ФЗ-152, ст. 14 ФЗ-149).

**Решение.** Двухзонная архитектура DWH:

- **Per-tenant raw zone** (`dwh.tenant_<id>.*`): сырые события и телеметрия конкретного тенанта. Используется только для отчётов и аналитики этого тенанта. Изолирована RLS + уровнем БД.
- **Shared anonymized zone** (`dwh.shared.*`): обезличенные агрегаты для общих ML-моделей (CV, прогноз расхода кормов). Попадание данных в эту зону — **только при явном opt-in согласии** через Self-Service.

**АгроТех Х (`is_internal_tenant=true`):** **не попадает в shared zone** независимо от opt-in. Это hard-coded правило в DWH ETL Service. Причина: невозможность подтвердить для конкурентов-клиентов, что внутренний тенант не имеет привилегий в обмене данных.

**Consent management:** таблица `tenant_consents` в SaaS Control PG:

| Поле | Тип | Назначение |
|---|---|---|
| `tenant_id` | UUID | FK |
| `scope` | enum | `ml_training`, `benchmarking`, `industry_analytics` |
| `granted_at` | timestamptz | время выдачи |
| `revoked_at` | timestamptz NULL | время отзыва |
| `granted_by` | UUID | пользователь, давший согласие |
| `legal_doc_version` | text | версия согласованного документа |

При отзыве согласия — DWH ETL прекращает поставку данных в shared zone и запускает retention-удаление на ближайший cycle (≤ 30 дней).

### 6.2 Threat Model (Multi-Tenancy, STRIDE-style)

| Категория | Угроза | Mitigation |
|---|---|---|
| **Spoofing** | Forged JWT с подменённым `tenant_id` | RSA-подпись Keycloak, JWKs кэшируются с TTL 5 мин; `tenant_id` в claim сравнивается с `tenant_id` ресурса при каждом запросе; обязательная проверка scope `tenant:<id>` в API Gateway |
| **Tampering** | Webhook spoofing — атакующий подделывает callback от провайдера эквайринга | HMAC-подписи на всех webhooks (как исходящих к клиенту, так и входящих от ЮKassa); per-tenant secret rotation раз в 90 дней через Vault |
| **Repudiation** | Тенант отрицает действие админа (отключение алертов перед инцидентом) | Audit-log в отдельной immutable Postgres-таблице `audit_log` (append-only, RLS через `tenant_id`) + копия в S3 WORM-bucket; retention 5 лет |
| **Information Disclosure** | Cross-tenant data exfiltration через ошибку в коде | Defense-in-depth: (1) tenant resolver middleware → (2) `SET app.tenant_id` в session → (3) RLS-политики `FORCE ROW LEVEL SECURITY` → (4) cross-tenant access tests в CI (ежедневно на staging); (5) query-level monitoring: alert на любые SQL-запросы без `WHERE tenant_id` или без RLS-context |
| **Information Disclosure** | SQL injection в tenant resolver | Параметризованные запросы (никогда не интерполировать `tenant_id` в строку SQL); валидация формата UUID на входе middleware |
| **Information Disclosure** | Side-channel в shared DB (timing, cache) для Schema-per-Tenant | Connection pooling per tenant (изолированные пулы pgbouncer); rate-limit per tenant; monitoring на аномальные latency-паттерны |
| **Denial of Service** | Один тенант DDoS-ит платформу через API или CV-события | Rate-limit per tenant per tariff в API Gateway; circuit breakers в доменных сервисах; quota suspension в Subscription Service |
| **Elevation of Privilege** | Тенант получает scope `saas:admin` через misconfiguration | Scope `saas:admin` выдаётся только через manual provisioning из Vault; никогда не присваивается через self-service; ежемесячный audit ролей |

Threat model — основа для security-checklist каждого PR. Любое изменение, затрагивающее tenant_id, JWT, webhook, RLS — требует security review.

### 6.3 Tariff Migration Process (между уровнями изоляции)

| Переход | Метод | Downtime для тенанта | Окно |
|---|---|---|---|
| Schema → Database | `pg_dump --schema=tenant_<id>` → `pg_restore` в новый БД-instance → atomic switch routing в Tenant Connection Router → cleanup схемы из shared cluster | **5–15 мин read/write read-only** | Согласуется с тенантом, обычно ночь по часовому поясу тенанта |
| Database → Instance | Logical replication через **Debezium → Kafka → target PG** + dual-write на 24ч → cutover routing → validation 7 дней → удаление source | **Минуты на cutover** | Согласуется; для Enterprise — без downtime через CRDB-style hand-off (отдельный roadmap) |

**SLA-фиксация:** для Pro/Business — миграция не чаще раза в квартал, окно обслуживания согласуется с тенантом за 14 дней. Для Enterprise — без downtime, individualized SLA.

**Runbook (Schema → Database):**
1. T-7d: уведомление тенанта, согласование окна.
2. T-1d: backup схемы.
3. T-0: `Subscription Service` ставит тенанта в `migrating` (read-only для портала).
4. T+0: `pg_dump` + `pg_restore` (typical 10–60 GB ≈ 5–15 минут).
5. T+0: switch routing в `tenant_connection_router` атомарно.
6. T+5m: smoke-tests (login, читаются ли animals, incidents).
7. T+10m: тенант возвращается в `active`. Notification на email.
8. T+24h: cleanup старой схемы.

### 6.4 Billing Ledger separation

**Проблема.** Usage Metering Service хранит счётчики в ClickHouse — это правильный выбор для аналитики (high cardinality, fast aggregations), но **неподходящий для биллинга**: ClickHouse не транзакционен, eventual consistency, нет гарантий точных значений на момент закрытия счёта.

**Решение.** Двухуровневая схема:

- **ClickHouse** (`metering.usage_events`): hot path — все события в реальном времени, для дашбордов и анти-абуза, retention 90 дней.
- **Postgres `billing.usage_ledger`** (transactional, ACID): hourly flush из ClickHouse через Metering Service. Хранит закрытые часовые агрегаты `(tenant_id, metric, hour) → count, gb, calls`. Иммутабельные после `closed_at`. **Только эта таблица — источник истины для биллинга**.

Billing Service читает только `usage_ledger` при формировании счёта. Расхождение между дашбордом тенанта (ClickHouse) и фактическим счётом (Postgres) — известное явление, объясняется в FAQ: «дашборд — близко к реальному времени, счёт — фиксированные закрытые периоды».

---

## Decision Outcome (резюме)

Принято **проектное решение** для эволюции в SaaS:

1. **Изоляция данных**: гибридная стратегия по тарифам (Schema → Database → Instance).
2. **Биллинг**: 6 сервисов SaaS Control Plane + Strategy-pattern для платёжных провайдеров (ЮKassa default, СБП для B2B, CloudPayments резерв) + Контур.Диадок для ЭДО. Источник истины для счетов — Postgres `usage_ledger`, не ClickHouse.
3. **API**: REST/OpenAPI как default + gRPC по запросу + webhooks (HMAC + retry + DLQ) + версионирование + rate-limit per tariff.
4. **Dev-портал**: Backstage с авто-генерацией документации и SDK из OpenAPI.
5. **To-Be**: все доменные сервисы переходят в tenant-aware режим; добавляется SaaS Control Plane; UI расщепляется на 3 портала (tenant, self-service, admin) + Dev Portal.
6. **Migration plan**: 5 фаз (Foundation → Self-Service → Billing → API/Dev-Portal → Enterprise). Phase 0 — критическая, без неё блокируется всё остальное.
7. **Compliance**: данные АгроТех Х никогда не попадают в shared DWH zone, независимо от opt-in. Threat model задаёт security-checklist для всех PR, затрагивающих tenant_id / JWT / RLS / webhooks.

---

## Compromises и Risks (общие для эволюции)

| Категория | Описание | Митигация |
|---|---|---|
| **Compromise** | Tenant-aware рефакторинг всех доменных сервисов — большая работа | Делается итеративно: сначала middleware и tenant context, потом hardening (RLS, audit) |
| **Compromise** | Гибридная изоляция = более сложная инфраструктура | Migration-as-a-service: миграция тенанта между уровнями изоляции — типовой runbook |
| **Risk** | Утечка данных между тенантами при ошибке кода | Defense-in-depth (RLS), ежедневные cross-tenant access tests, audit-log, bug-bounty |
| **Risk** | Зависимость от ЮKassa (если упадёт — нет приёма платежей) | Strategy-pattern + переключение на CloudPayments автоматическое; СБП для B2B |
| **Risk** | Регуляторные изменения в РФ для SaaS-агросектора | Юридический мониторинг; гибкость через abstraction layers |
| **Risk** | Конфликт between own use (Агрохолдинг X) и третьих клиентов (приоритет, фичи) | Чётко выделенный «обычный тенант»-режим для X, без привилегий: фичефлаги, тарифные лимиты, доступ через тот же Self-Service. Запрет на попадание в shared DWH zone (см. п. 6.1) — hardcoded |
| **Limitation** | Cross-tenant ML возможен только при opt-in | Прозрачный consent flow в Self-Service + DWH ETL обезличивает данные. Consent management через таблицу `tenant_consents` (см. п. 6.1) |
| **Limitation** | Maintenance windows нужно координировать с тенантами | Tier-based: Enterprise — индивидуальные окна; остальные — общие, с 7-дневным уведомлением |

---

## References

- [Task1/ADR.md](../Task1/ADR.md) — стратегия Build vs Buy.
- [Task2/ADR.md](../Task2/ADR.md) — bounded contexts и контейнерная архитектура MVP.
- [Task3/](../Task3/) — детализация компонентов C3 / кода C4.
- [Task4/ADR.md](../Task4/ADR.md) — критерии выбора и финальный выбор Build.
- Диаграммы изоляции: [c2-isolation-schema](./c2-isolation-schema.puml), [c2-isolation-database](./c2-isolation-database.puml), [c2-isolation-instance](./c2-isolation-instance.puml).
- Финальная архитектура To-Be: [c1-tobe-saas](./c1-tobe-saas.puml), [c2-tobe-saas](./c2-tobe-saas.puml).
- Пример интеграции: [c2-integration-example](./c2-integration-example.puml).
- Детализация SaaS Control Plane (C3): [c3-billing-service](./c3-billing-service.puml), [c3-payment-adapter](./c3-payment-adapter.puml).
- Multi-region deployment view: [c2-saas-multiregion](./c2-saas-multiregion.puml).
- [Multi-tenant SaaS architecture (Microsoft)](https://learn.microsoft.com/en-us/azure/architecture/guide/multitenant/overview)
- [Multi-tenant data isolation patterns (AWS)](https://docs.aws.amazon.com/whitepapers/latest/saas-tenant-isolation-strategies/saas-tenant-isolation-strategies.html)
- [Backstage developer portal](https://backstage.io/)
- [ЮKassa REST API](https://yookassa.ru/developers)
- [Контур.Диадок API](https://www.diadoc.ru/api)
