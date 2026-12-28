# OrderFlow 0.1

A small learning MVP: a clothing shop with a catalogue, inventory and **fictitious** orders.
Java 21, Spring Boot 4.2, Maven, PostgreSQL 17, Apache Kafka 4.2 (KRaft). Everything runs locally:
no cloud, payments, secrets or external services at runtime.

## Run

Needs Docker with Compose. The first build downloads images and Maven dependencies.

```bash
docker compose up --build -d
```

```bash
./scripts/smoke.sh
```

Open <http://localhost:8080>. Stop and delete the demo data with:

```bash
docker compose down -v
```

To run the app from your own JDK 21 and Maven instead:

```bash
docker compose up -d postgres kafka
```

```bash
mvn spring-boot:run
```

## Test

Needs Docker (Testcontainers starts real PostgreSQL and Kafka).

```bash
mvn verify
```

Covers order rules, the REST API, oversell and same-key concurrency, rollback, the outbox when the
broker fails, and duplicate delivery to the consumer.

## API

| Method and path | Purpose |
|---|---|
| `GET /api/products` | Catalogue with available stock |
| `POST /api/orders` | Place an order; requires an `Idempotency-Key` header (8–64 of `A-Z a-z 0-9 _ -`) |
| `GET /api/orders`, `GET /api/orders/{id}` | Latest 20 orders, or one order |
| `GET /api/pipeline` | Outbox and consumer counters |
| `GET /actuator/health` | Health |

`201` created · `200` replay (`Idempotent-Replay: true`) · `400` invalid · `409` not enough stock ·
`422` unknown product, or key reused with a different request.

```bash
curl -i http://localhost:8080/api/orders \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: example-0001' \
  -d '{"customerName":"Ada","lines":[{"sku":"CAP-CLAY-U","quantity":1}]}'
```

## Design

```mermaid
flowchart LR
  UI[Browser] -->|POST + Idempotency-Key| O[orders]
  subgraph TX[one PostgreSQL transaction]
    OR[(orders)]
    S[(stock)]
    OB[(outbox)]
  end
  O --> OR & S & OB
  OB --> R[OutboxRelay] --> K[[Kafka]] --> C[fulfilment consumer] --> T[(picking ticket)]
```

A modular monolith. Stock is reserved with a conditional `UPDATE`; order, stock and event commit
together; delivery is at-least-once and the consumer deduplicates. Reasons, alternatives and failure
modes are on the **How it works / Design decisions** page.

## CI

[`.github/workflows/ci.yml`](.github/workflows/ci.yml) is manual (`workflow_dispatch`) only and has
read-only permissions. It has **not** been run. It never publishes an image.

## Screenshots

| Page | Desktop | Mobile |
|---|---|---|
| Demo | ![Demo, desktop](docs/screenshots/demo-desktop.png) | <img src="docs/screenshots/demo-mobile.png" width="220" alt="Demo, mobile"> |
| Design decisions | ![Design, desktop](docs/screenshots/design-desktop.png) | <img src="docs/screenshots/design-mobile.png" width="220" alt="Design, mobile"> |
| CI Pipeline | ![CI, desktop](docs/screenshots/ci-desktop.png) | <img src="docs/screenshots/ci-mobile.png" width="220" alt="CI, mobile"> |

## Limits

No authentication, payments, order cancellation, stock expiry, dead-letter replay or data retention.
The database uses `trust` authentication and all ports are bound to `127.0.0.1`: local use only.

## License

[MIT](LICENSE)
