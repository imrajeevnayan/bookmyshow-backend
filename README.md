<div align="center">

# BookMyShow Backend

**An event-driven movie ticketing backend engineered around one invariant: a seat is never double-booked.**

[![Java](https://img.shields.io/badge/Java-21-orange?logo=openjdk&logoColor=white)](https://openjdk.org/projects/jdk/21/)
[![Spring Boot](https://img.shields.io/badge/Spring_Boot-3.5-6DB33F?logo=springboot&logoColor=white)](https://spring.io/projects/spring-boot)
[![Spring Cloud](https://img.shields.io/badge/Spring_Cloud-2025.0-6DB33F?logo=spring&logoColor=white)](https://spring.io/projects/spring-cloud)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Redis](https://img.shields.io/badge/Redis-7.4-DC382D?logo=redis&logoColor=white)](https://redis.io/)
[![Kafka](https://img.shields.io/badge/Kafka-3.9-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Elasticsearch](https://img.shields.io/badge/Elasticsearch-8.17-005571?logo=elasticsearch&logoColor=white)](https://www.elastic.co/)
[![Docker](https://img.shields.io/badge/Docker_Compose-ready-2496ED?logo=docker&logoColor=white)](https://docs.docker.com/compose/)
[![Tests](https://img.shields.io/badge/tests-58_passing-brightgreen)]()

[Architecture](#architecture) · [Services](#service-map) · [Getting Started](#getting-started) · [APIs](#apis--security) · [Testing](#testing--verification) · [Documentation](#documentation)

</div>

---

## Why This Project?

Most booking demos stop at CRUD. This project treats ticket booking as a distributed systems problem:

- **No double booking, ever** — PostgreSQL is the authoritative inventory; Redis is only a fail-closed contention filter.
- **Database per service** — each bounded context owns its schema and data.
- **Event-driven coordination** — transactional outbox, idempotent consumers, retries and DLQ companions.
- **Zero-trust security** — RS256 JWTs validated at both the edge and each service, with scoped internal service tokens.
- **Built to be explained** — architecture, API, database, event and sequence designs are documented before implementation.

> **Design principle:** correctness over cleverness. Locks, retries and events are explicit and bounded.

## Architecture

```mermaid
flowchart LR
    Client(["Clients"]) --> GW["API Gateway<br/>:8080"]

    GW -->|"/api/v1/users/**<br/>/.well-known/jwks.json"| User["user-service<br/>:8081"]
    GW -.-> Future["movie · theatre · show<br/>inventory · booking · payment<br/>search · notification"]

    User --> UserDB[("user_db")]
    Future --> OtherDB[("Per-service databases")]

    GW --> Redis[("Redis cache<br/>rate limits")]
    GW -.-> Kafka[("Kafka<br/>events + DLQ")]
    Future -.-> Kafka

    User -.-> JWKS["RS256 JWKS"]
    GW -.->|"validates JWT"| JWKS
```

| Layer | Responsibility |
|---|---|
| **API Gateway** | Reactive Spring Cloud Gateway: routing, JWT validation, coarse RBAC, rate limiting, header sanitization, correlation IDs, uniform error envelopes |
| **Discovery & Config** | Eureka service registry and Spring Cloud Config Server (native profile for local development) |
| **Business services** | Spring MVC + JPA + Flyway, one database per service, zero-trust JWT validation |
| **Messaging** | Kafka (KRaft) with 15 domain topics, each with a `.dlq` companion |
| **Observability** | Actuator, Prometheus, Grafana, Micrometer tracing with OpenTelemetry and Jaeger |

## Tech Stack

| Category | Technologies |
|---|---|
| **Language & runtime** | Java 21 |
| **Frameworks** | Spring Boot 3.5.16, Spring Cloud 2025.0.3, Spring Security, Spring Cloud Gateway, Spring Data JPA, OpenFeign |
| **Databases & migrations** | PostgreSQL 16, Flyway |
| **Caching & locking** | Redis 7.4 — separate cache (`allkeys-lru`) and seat-lock (`noeviction`) instances |
| **Messaging** | Apache Kafka 3.9.0 (KRaft) |
| **Search** | Elasticsearch 8.17.0 |
| **Observability** | Actuator, Micrometer, Prometheus 2.55.1, Grafana 11.3.0, OpenTelemetry, Jaeger 1.62.0 |
| **API docs** | springdoc-openapi / Swagger UI |
| **Testing** | JUnit 5, MockMvc, WebTestClient, Testcontainers (PostgreSQL) |
| **Build & tooling** | Maven 3.9+, Docker Compose, Multi-stage Dockerfiles |

## Service Map

| Service | Port | Database | Status |
|---|---:|---|---|
| `discovery-server` | 8761 | — | Implemented |
| `config-server` | 8888 | — | Implemented |
| `api-gateway` | 8080 | — | Implemented |
| `user-service` | 8081 | `user_db` | Implemented |
| `movie-service` | TBD | `movie_db` | Next |
| `theatre-service` | TBD | `theatre_db` | Planned |
| `show-service` | TBD | `show_db` | Planned |
| `inventory-service` | TBD | `inventory_db` | Planned |
| `booking-service` | TBD | `booking_db` | Planned |
| `payment-service` | TBD | `payment_db` | Planned |
| `search-service` | TBD | Elasticsearch | Planned |
| `notification-service` | TBD | `notification_db` | Planned |

Business services are added one at a time as complete vertical slices; modules are not scaffolded empty ahead of implementation.

## Repository Layout

```text
.
├── pom.xml                     # Maven parent and dependency management
├── docker-compose.yml          # Local infrastructure and application services
├── .env.example                # Local environment template
├── discovery-server/           # Eureka service registry
├── config-server/              # Spring Cloud Config server (native profile)
├── api-gateway/                # Reactive gateway: auth, RBAC, rate limits, routing
├── user-service/               # Identity, JWKS, refresh tokens, service tokens
├── infrastructure/
│   ├── docker/postgres/init/   # Creates one logical database per service
│   ├── kafka/                  # Topic and DLQ initialization
│   ├── redis/                  # Separate cache and lock Redis configs
│   ├── monitoring/             # Prometheus and Grafana provisioning
│   └── kubernetes/             # Kubernetes deployment notes (planned)
└── docs/                       # Architecture, API, DB, Kafka and sequence docs
```

## Key Design Invariants

| Invariant | Implementation |
|---|---|
| **Single source of truth for seats** | Inventory state is authoritative in PostgreSQL and guarded by transactional rules |
| **Fast contention filter** | Redis seat-lock checks fail closed; Redis is never the source of seat truth |
| **Strict expiry** | Seat-hold expiration uses database time and canonical lock ordering |
| **Reliable event publication** | Domain events are written through a transactional outbox in the same DB transaction |
| **Safe redelivery** | Consumers are idempotent; retries have bounded backoff; poison messages go to `.dlq` topics |
| **Defense in depth** | Gateway and downstream services both validate JWTs and enforce authorization |
| **Small blast radius** | Each service owns its database and exposes contracts rather than sharing tables |

## Getting Started

### Prerequisites

- Java 21
- Maven 3.9+
- Docker Engine with Docker Compose v2

### 1. Clone

```bash
git clone https://github.com/imrajeevnayan/bookmyshow-backend.git
cd bookmyshow-backend
```

### 2. Configure local environment

```bash
cp .env.example .env
```

Local defaults are for development only. Production deployments must supply separate credentials per service, database and environment.

### 3. Start infrastructure

```bash
docker compose up -d \
  postgres redis-locks redis-cache kafka kafka-init \
  elasticsearch jaeger prometheus grafana
```

> **Port note:** if a local PostgreSQL service occupies port `5432`, stop it or remap the Compose port before starting the stack.

### 4. Run the services

**With Docker Compose:**

```bash
docker compose up -d --build discovery-server config-server user-service api-gateway
```

**Or from Maven** (start `discovery-server` and `config-server` first):

```bash
mvn -pl discovery-server spring-boot:run
mvn -pl config-server spring-boot:run
mvn -pl user-service spring-boot:run
mvn -pl api-gateway spring-boot:run
```

### Local Ports

| Component | Port | Notes |
|---|---:|---|
| API Gateway | 8080 | Public edge; `/actuator/health` |
| User service | 8081 | Identity APIs; JWKS at `/.well-known/jwks.json`; internal `/internal/**` and `/oauth2/token` |
| Config Server | 8888 | Native profile; configuration served from its classpath |
| Discovery Server (Eureka) | 8761 | Service registry UI/API |
| PostgreSQL | 5432 | `user_db`, `movie_db`, `theatre_db`, `show_db`, `inventory_db`, `booking_db`, `payment_db`, `notification_db` |
| Redis cache | 6379 | `allkeys-lru`; gateway rate limits and read caches |
| Redis locks | 6380 | `noeviction`; seat-lock contention filter only |
| Kafka | 9092 | External listener; internal Docker listener on `kafka:29092` |
| Elasticsearch | 9200 | Single-node local cluster, security disabled for local use only |
| Jaeger UI | 16686 | OTLP collectors on 4317/4318 |
| Prometheus | 9090 | Scrapes Gateway, Discovery, Config and User service metrics |
| Grafana | 3000 | Admin credentials from `.env` (fallback local defaults) |

## APIs & Security

### API Gateway

- Routes `/api/v1/**` to services through Eureka (`lb://...`); **`/internal/**` is never routed**.
- Validates RS256 access JWTs against the user-service JWKS (`JWKS_URI`), including issuer and audience.
- Applies coarse-grained RBAC (ADMIN write routes); ownership is enforced downstream.
- Strips client-supplied identity/internal headers before forwarding.
- Generates or validates `X-Correlation-Id` and returns it on every response.
- Applies route-specific token-bucket rate limits backed by Redis with an in-memory fallback. Because fallback keeps the gateway serving during a Redis outage, the Redis health indicator is disabled by default in readiness checks (enable with `REDIS_HEALTH_ENABLED=true` to mark instances unready on Redis loss).
- Returns a standard JSON error envelope for authentication, authorization, rate-limit and downstream failures.

Gateway environment variables include `JWKS_URI`, `JWT_ISSUER`, `JWT_AUDIENCE`, `EUREKA_DEFAULT_ZONE`, `REDIS_HOST`, `REDIS_PORT` and `CORS_ALLOWED_ORIGINS`.

### User Service APIs

| Method | Path | Auth | Summary |
|---|---|---|---|
| `POST` | `/api/v1/users/register` | Public | Register a customer; normalize email/phone; assign `CUSTOMER` role |
| `POST` | `/api/v1/users/login` | Public | Verify credentials and issue access + refresh tokens |
| `POST` | `/api/v1/users/refresh` | Public | Rotate refresh token within its family; detect reuse |
| `POST` | `/api/v1/users/logout` | Bearer | Idempotently revoke the presented token family |
| `GET` | `/api/v1/users/me` | Bearer | Return current user profile |
| `GET` | `/.well-known/jwks.json` | Public | Publish RS256 public keys (`kid`, `kty`, `n`, `e`, `alg`, `use`) |
| `POST` | `/oauth2/token` | HTTP Basic client credentials | Issue short-lived scoped service JWTs |
| `GET` | `/internal/v1/users/{userId}/contact` | Service JWT (`aud=user-service`, scope `user:contact:read`) | Internal contact lookup; `Cache-Control: no-store` |

### Identity & Token Model

- **Access tokens:** RS256, 15-minute TTL, claims `sub`, `roles`, `token_version`, `jti`, `iss`, `aud=bookmyshow-api`, `iat`, `exp`.
- **JWKS:** private key material is never exposed; configure `JWT_PRIVATE_KEY` as a base64 PKCS#8 RSA private key from a secret store. If omitted, an ephemeral key is generated at startup with a warning (local development only).
- **Refresh tokens:** opaque 256-bit random values; only SHA-256 hashes stored. Rotation happens in a family under a row lock; reuse of a revoked token revokes the whole family.
- **Passwords & lockout:** BCrypt strength 12; five consecutive failures lock the account for 15 minutes; temporary locks expire automatically.
- **Service tokens:** `POST /oauth2/token` implements OAuth2 client credentials. Service JWTs are short-lived (5 minutes) and carry `client_id`, `scope` and `aud` (for example `user-service`).
- **Local client:** `notification-service` with scope `user:contact:read` and audience `user-service`; override the secret with `NOTIFICATION_SERVICE_CLIENT_SECRET`.
- **OpenAPI:** Swagger UI at `/swagger-ui.html` and docs at `/v3/api-docs` (local development; not routed through the Gateway).

User-service environment variables include `USER_DB_URL`, `USER_DB_USERNAME`, `USER_DB_PASSWORD`, `EUREKA_DEFAULT_ZONE`, `JWT_ISSUER`, `JWT_AUDIENCE`, `JWT_SERVICE_AUDIENCE`, `JWT_KEY_ID`, `JWT_PRIVATE_KEY` and `NOTIFICATION_SERVICE_CLIENT_SECRET`.

## Testing & Verification

Run the full build and test suite:

```bash
mvn clean verify
```

### Current Results

| Module | Tests | Result |
|---|---:|---|
| `discovery-server` | 1 | Pass |
| `config-server` | 3 | Pass |
| `api-gateway` | 41 | Pass |
| `user-service` | 13 | Pass (Testcontainers + PostgreSQL 16) |
| **Total** | **58** | **Pass** |

`user-service` integration tests use Testcontainers (`postgres:16-alpine`); they run automatically when Docker is available and are skipped when Docker is not running.

`docker compose config --quiet` validates successfully. The full Compose stack has not been smoke-tested in this environment yet because a local PostgreSQL service occupies port `5432`.

## Phase Roadmap

| Phase | Scope | Status |
|---|---|---|
| 1 | Architecture, HLD, LLD, DB/API/Kafka design | Complete |
| 2 | Parent POM, infrastructure Compose, discovery/config servers, API Gateway | Complete (45 tests green) |
| 3 | User, Movie, Theatre, Show services | In progress — `user-service` complete; `movie-service` next |
| 4 | Inventory concurrency core | Planned |
| 5 | Booking and Saga | Planned |
| 6 | Payment sandbox, webhooks, refunds | Planned |
| 7 | Event-driven producers/consumers, outbox, DLQ | Planned |
| 8 | Search, caching, resilience, notifications, QR | Planned |
| 9 | Testing, Docker images, Kubernetes, observability, CI/CD | Planned |

## Documentation

| Document | What it covers |
|---|---|
| [HLD](docs/HLD.md) | High-level system design and component boundaries |
| [Architecture](docs/architecture.md) | Architecture principles, service interactions and runtime views |
| [LLD](docs/LLD.md) | Detailed service design, flows and sequencing |
| [Database Design](docs/database-design.md) | Per-service schemas and Flyway migration strategy |
| [API Specification](docs/api-specification.md) | Endpoint contracts, DTOs, errors and status codes |
| [Kafka Event Design](docs/kafka-event-design.md) | Topics, event envelopes, idempotency and DLQ strategy |
| [Sequence Diagrams](docs/sequence-diagrams.md) | End-to-end interaction flows |
| [Architecture Decision Records](docs/architecture-decisions/README.md) | Key trade-offs and the reasoning behind them |

---

<div align="center">

Built with Java 21, Spring Boot and a healthy respect for distributed locks.

</div>
