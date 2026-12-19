# BookMyShow Backend

Industry-level movie ticket booking backend built with Java 21, Spring Boot 3, Spring Cloud, PostgreSQL, Redis, Apache Kafka and Elasticsearch.

This repository follows a database-per-service, event-driven microservices architecture designed around one hard invariant: **a seat is never double-booked**.

## Documentation

- [HLD](docs/HLD.md)
- [Architecture](docs/architecture.md)
- [LLD](docs/LLD.md)
- [Database Design](docs/database-design.md)
- [API Specification](docs/api-specification.md)
- [Kafka Event Design](docs/kafka-event-design.md)
- [Sequence Diagrams](docs/sequence-diagrams.md)
- [Architecture Decision Records](docs/architecture-decisions/README.md)

## Repository Layout

```text
.
├── pom.xml                     # Maven parent and dependency management
├── docker-compose.yml          # Local infrastructure and infrastructure apps
├── infrastructure/
│   ├── docker/postgres/init/   # Creates one logical database per service
│   ├── kafka/                  # Topic initialization
│   ├── redis/                  # Separate lock and cache Redis configs
│   └── monitoring/             # Prometheus and Grafana provisioning
├── discovery-server/           # Eureka service registry
├── config-server/              # Spring Cloud Config server (native profile for local)
├── api-gateway/                # Reactive Spring Cloud Gateway (edge auth, RBAC, rate limiting)
├── user-service/               # Phase 3: identity, JWKS, refresh tokens, service tokens
├── movie-service/              # Phase 3 (next)
├── theatre-service/            # Phase 3
├── show-service/               # Phase 3
├── inventory-service/          # Phase 4
├── booking-service/            # Phase 5
├── payment-service/            # Phase 6
├── search-service/             # Phase 8
├── notification-service/       # Phase 8
└── docs/                       # Architecture and design documents
```

**Current status:** Phase 1 (architecture) and Phase 2 (project initialization, local infrastructure, discovery/config servers and API Gateway) are complete. Phase 3 is in progress: `user-service` is implemented and verified; `movie-service` is next, followed by `theatre-service` and `show-service`. Business services are added one at a time; they are not scaffolded as empty modules.

## Prerequisites

- Java 21
- Maven 3.9+
- Docker Engine with Docker Compose v2 (for local infrastructure)

## Build and Test

```bash
mvn clean verify
```

Run only the API Gateway:

```bash
mvn -pl api-gateway -am spring-boot:run
```

## Local Infrastructure

Copy `.env.example` to `.env` if you want to override local passwords, then start infrastructure:

```bash
docker compose up -d postgres redis-locks redis-cache kafka kafka-init elasticsearch jaeger prometheus grafana
```

Start the infrastructure applications either in Docker:

```bash
docker compose up -d --build discovery-server config-server user-service api-gateway
```

or from your IDE/Maven after starting `discovery-server` and `config-server`:

```bash
mvn -pl discovery-server spring-boot:run
mvn -pl config-server spring-boot:run
mvn -pl user-service spring-boot:run
mvn -pl api-gateway spring-boot:run
```

### Local Ports

| Component | Port | Notes |
|---|---|---|
| API Gateway | 8080 | Public edge; `/actuator/health` |
| User service | 8081 | Identity APIs; JWKS at `/.well-known/jwks.json`; internal `/internal/**` and `/oauth2/token` |
| Config Server | 8888 | Native profile; configuration served from its classpath |
| Discovery Server (Eureka) | 8761 | Service registry UI/API |
| PostgreSQL | 5432 | Databases `user_db`, `movie_db`, `theatre_db`, `show_db`, `inventory_db`, `booking_db`, `payment_db`, `notification_db` |
| Redis cache | 6379 | `allkeys-lru`; gateway rate limits and read caches |
| Redis locks | 6380 | `noeviction`; seat-lock contention filter only |
| Kafka | 9092 | External listener; internal Docker listener on `kafka:29092` |
| Elasticsearch | 9200 | Single-node local cluster, security disabled for local use only |
| Jaeger UI | 16686 | OTLP collectors on 4317/4318 |
| Prometheus | 9090 | Scrapes Gateway, Discovery, Config and User service actuator metrics |
| Grafana | 3000 | Admin credentials from `.env` (fallback local defaults) |

> Local credentials in `.env.example` and Compose are for development only. Do not reuse them in a deployed environment. In production, each service gets a separate PostgreSQL instance/role and separate credentials.

## API Gateway Behavior

- Routes `/api/v1/**` to services through Eureka (`lb://...`); `/internal/**` is never routed.
- Validates RS256 access JWTs against the user-service JWKS (`JWKS_URI`) including issuer and audience.
- Applies coarse-grained RBAC (ADMIN write routes); ownership is enforced by downstream services.
- Strips client-supplied identity/internal headers before forwarding.
- Generates or validates `X-Correlation-Id` and returns it on every response.
- Applies route-specific token-bucket rate limits backed by Redis with an in-memory fallback. Because fallback keeps the gateway serving during a Redis outage, the Redis health indicator is disabled by default in gateway readiness checks (enable with `REDIS_HEALTH_ENABLED=true` if you prefer Redis loss to mark instances unready).
- Returns the standard JSON error envelope for authentication, authorization, rate-limit and downstream failures.

Configuration environment variables for the gateway include `JWKS_URI`, `JWT_ISSUER`, `JWT_AUDIENCE`, `EUREKA_DEFAULT_ZONE`, `REDIS_HOST`, `REDIS_PORT`, `CORS_ALLOWED_ORIGINS`.

## User Service Behavior

`user-service` owns `user_db` and is the identity authority for the platform:

- Public APIs (through the Gateway): `POST /api/v1/users/register`, `POST /api/v1/users/login`, `POST /api/v1/users/refresh`, `POST /api/v1/users/logout` (Bearer required), `GET /api/v1/users/me` (Bearer required).
- `GET /.well-known/jwks.json` publishes the RS256 public key (`kid`, `kty`, `n`, `e`, `alg`, `use`); private key material is never exposed.
- Access JWTs: 15-minute TTL, claims `sub`, `roles`, `token_version`, `jti`, `iss`, `aud`, `iat`, `exp`.
- Refresh tokens: opaque 256-bit random values; only SHA-256 hashes are stored. Refresh rotates tokens in a family; reuse of a revoked token revokes the whole family.
- Passwords: BCrypt strength 12. Five consecutive failures lock the account for 15 minutes; temporary lock expires automatically.
- Internal service auth: `POST /oauth2/token` implements the OAuth2 client-credentials grant for configured service clients. Issued service JWTs are short-lived and carry `client_id`, `scope` and `aud` (for example `user-service`).
- Internal API: `GET /internal/v1/users/{userId}/contact` requires a service token with `aud=user-service` and scope `user:contact:read`; responses use `Cache-Control: no-store`.
- Local default client: `notification-service` with scopes `user:contact:read` and audience `user-service`; override its secret with `NOTIFICATION_SERVICE_CLIENT_SECRET`.

User-service environment variables include `USER_DB_URL`, `USER_DB_USERNAME`, `USER_DB_PASSWORD`, `EUREKA_DEFAULT_ZONE`, `JWT_ISSUER`, `JWT_AUDIENCE`, `JWT_SERVICE_AUDIENCE`, `JWT_KEY_ID`, `JWT_PRIVATE_KEY` and `NOTIFICATION_SERVICE_CLIENT_SECRET`. Configure `JWT_PRIVATE_KEY` as a base64 PKCS#8 RSA private key from a secret store outside local development; when omitted, an ephemeral key is generated at startup and logged as a warning.

User-service exposes OpenAPI/Swagger at `/v3/api-docs` and `/swagger-ui.html` (allowed without auth in local development). Swagger UI is not routed through the API Gateway.

Local integration tests for `user-service` use Testcontainers (`postgres:16-alpine`). They run when Docker is available and are skipped automatically when Docker is not running.

Verification in this environment: `mvn clean verify` passes with 58 tests — `discovery-server` (1), `config-server` (3), `api-gateway` (41) and `user-service` (13 Testcontainers integration tests against PostgreSQL 16). `docker compose config --quiet` is valid. The full Compose stack has not been started here yet because a local PostgreSQL service occupies port 5432; stop that service or remap the Compose port before running `docker compose up`.

## Phase Status

| Phase | Scope | Status |
|---|---|---|
| 1 | Architecture, HLD, LLD, DB/API/Kafka design | Complete |
| 2 | Parent POM, infrastructure Compose, discovery/config servers, API Gateway | Complete (45 tests green; Compose runtime smoke test pending port 5432 availability) |
| 3 | User, Movie, Theatre, Show services | In progress: `user-service` complete (13 integration tests green); movie/theatre/show next |
| 4 | Inventory concurrency core | Pending |
| 5 | Booking and Saga | Pending |
| 6 | Payment sandbox, webhooks, refunds | Pending |
| 7 | Event-driven producers/consumers, outbox, DLQ | Pending |
| 8 | Search, caching, resilience, notifications, QR | Pending |
| 9 | Testing, Docker images, Kubernetes, observability, CI/CD | Pending |
