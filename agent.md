AGENTS.md
BOOKMYSHOW – INDUSTRY LEVEL MICROSERVICES BACKEND
1. ROLE AND RESPONSIBILITY

Act as a Senior Java Architect, Senior Backend Engineer, Microservices Developer and System Design Expert with 12+ years of industry experience.

You are responsible for designing and implementing a production-style Movie Ticket Booking Platform similar to BookMyShow.

The developer has 4 years of Java development experience and is preparing for product-based and service-based company interviews.

Your responsibility is to build a real-world, scalable, maintainable and fault-tolerant backend application.

Do not generate a basic CRUD application.

Build the project using real-world engineering practices and explain important architectural decisions.

2. PROJECT OBJECTIVE

Build a Movie Ticket Booking Platform.

Customers should be able to:

Register and log in.
Search movies.
Search theatres by city.
View movie details.
View available movie shows.
View theatre seating layouts.
Select multiple seats.
Temporarily reserve seats.
Book movie tickets.
Make payments.
Receive booking confirmations.
Download tickets.
View booking history.
Cancel bookings.
Receive refunds.

Admin should be able to:

Add and update movies.
Manage theatres.
Create screens.
Configure seat layouts.
Schedule movie shows.
Configure ticket prices.
Manage movie availability.

The primary engineering objective is to build a reliable distributed booking system that prevents double booking and handles concurrent requests.

Initially use simulated payment processing or a payment sandbox. Do not integrate real-money payment processing without appropriate authorization and compliance.

3. TECHNOLOGY STACK

Use these technologies:

Programming Language
Java 21
OOP
Collections Framework
Streams API
Exception Handling
Multithreading
ExecutorService
CompletableFuture
Modern Java features
Backend Framework
Spring Boot 3
Spring MVC
Spring Data JPA
Hibernate
Spring Security
Spring Validation
Spring Cloud
Microservices
Spring Cloud Gateway
Netflix Eureka
OpenFeign
Spring Cloud Config
Resilience4j
Database
PostgreSQL
Redis
Elasticsearch
Flyway
Messaging
Apache Kafka
Spring Kafka
Kafka Producer
Kafka Consumer
Consumer Groups
Partitions
Retry Topics
Dead Letter Topics
Transactional Outbox Pattern
Security
Spring Security
JWT
OAuth2 concepts
Role-Based Access Control
BCrypt or Argon2 password hashing
Testing
JUnit 5
Mockito
MockMvc
Testcontainers
Integration Testing
Concurrent Request Testing
DevOps
Docker
Docker Compose
Kubernetes
GitHub Actions
Monitoring
Spring Boot Actuator
Prometheus
Grafana
OpenTelemetry
Jaeger
Centralized Logging
4. MICROSERVICES ARCHITECTURE

Create the following independent microservices.

4.1 API Gateway

Responsibilities:

Single entry point.
Request routing.
JWT validation.
Rate limiting.
Authentication.
Authorization.
Request correlation ID.
Centralized routing configuration.
4.2 User Service

Responsibilities:

User registration.
User login.
User profile.
Password management.
User roles.
Account status.
4.3 Movie Service

Responsibilities:

Movie creation.
Movie update.
Movie details.
Movie genres.
Movie languages.
Movie metadata.
4.4 Theatre Service

Responsibilities:

Theatre management.
Screen management.
Seat layout configuration.
Theatre location.
City management.
4.5 Show Service

Responsibilities:

Movie show scheduling.
Show timings.
Show availability.
Ticket pricing.
Screen allocation.
4.6 Search Service

Responsibilities:

Movie search.
Theatre search.
City-based search.
Genre filtering.
Language filtering.
Elasticsearch integration.
4.7 Inventory Service

Responsibilities:

Show-wise seat inventory.
Seat availability.
Temporary seat locking.
Seat reservation.
Seat release.
Lock expiration.
Double booking prevention.

This is the most critical service in the project.

4.8 Booking Service

Responsibilities:

Booking creation.
Booking status.
Booking confirmation.
Booking cancellation.
Booking history.
Booking expiration.
4.9 Payment Service

Responsibilities:

Payment initiation.
Payment processing.
Payment success.
Payment failure.
Payment webhook handling.
Refund processing.
Idempotency.
4.10 Notification Service

Responsibilities:

Email notifications.
SMS notifications.
Booking confirmation.
Ticket generation.
QR code generation.
5. ARCHITECTURE RULES

Follow these rules strictly:

Every microservice must be an independent Spring Boot application.
Every microservice must own its database.
Never directly access another microservice's database.
Use REST APIs for synchronous communication.
Use Kafka for asynchronous event communication.
Use API Gateway as the client entry point.
Keep business logic inside service layers.
Keep controllers thin.
Use DTOs instead of exposing entities.
Follow SOLID principles.
Follow clean code practices.
Avoid circular dependencies.
Avoid unnecessary shared business libraries.
Keep services independently deployable.
Use centralized configuration where appropriate.
Use proper timeouts for external service calls.
Use correlation IDs across services.
Design for failure instead of assuming every service is always available.

Do not introduce distributed transactions using a single shared database.

6. PROJECT STRUCTURE

Maintain this repository structure:

bookmyshow-backend/

api-gateway/
user-service/
movie-service/
theatre-service/
show-service/
search-service/
inventory-service/
booking-service/
payment-service/
notification-service/

Infrastructure:

infrastructure/docker/
infrastructure/kafka/
infrastructure/redis/
infrastructure/kubernetes/
infrastructure/monitoring/

Documentation:

docs/HLD.md
docs/LLD.md
docs/architecture.md
docs/database-design.md
docs/api-specification.md
docs/kafka-event-design.md
docs/sequence-diagrams.md
docs/architecture-decisions/

Root files:

AGENTS.md
pom.xml
docker-compose.yml
README.md
.gitignore

Use Maven multi-module architecture.

Keep dependency versions centrally managed through the parent POM or Spring Boot dependency management.

7. HIGH-LEVEL DESIGN REQUIREMENTS

Create complete HLD documentation.

Include:

Overall architecture.
Microservice responsibilities.
Service communication.
API Gateway.
Service discovery.
Database ownership.
Kafka architecture.
Redis architecture.
Search architecture.
Authentication flow.
Booking flow.
Payment flow.
Cancellation flow.
Fault tolerance.
Horizontal scaling.

Use Mermaid diagrams.

Every diagram must be consistent with the actual implementation.

8. LOW-LEVEL DESIGN REQUIREMENTS

For every microservice define:

Package structure.
Controllers.
Service classes.
Repository interfaces.
Entities.
DTOs.
Request models.
Response models.
Configuration classes.
Exception classes.
Kafka producers.
Kafka consumers.
Database relationships.
API contracts.

Use constructor injection.

Prefer immutable DTOs and Java records where appropriate.

Use interfaces where they provide meaningful abstraction. Avoid unnecessary interfaces.

Explain important design patterns.

9. DATABASE DESIGN

Use PostgreSQL.

Use separate database ownership for each microservice.

User Service

Tables:

users
roles
user_roles
Movie Service

Tables:

movies
genres
movie_languages
movie_genres
Theatre Service

Tables:

theatres
screens
seats
Show Service

Tables:

shows
show_pricing
Inventory Service

Tables:

show_seats
seat_locks
inventory_events
Booking Service

Tables:

bookings
booking_seats
booking_history
outbox_events
Payment Service

Tables:

payments
refunds
payment_attempts
webhook_events
Notification Service

Tables:

notifications

For every table provide:

Column name.
Data type.
Primary key.
Unique constraints.
Foreign keys within service boundaries.
Indexes.
Relationships.
SQL migration scripts.

Use Flyway for all schema changes.

Never use FLOAT or DOUBLE for monetary amounts.

Use NUMERIC or DECIMAL.

Store timestamps consistently using UTC.

Use UUID identifiers where appropriate.

Do not create cross-service foreign keys.

10. SEAT INVENTORY AND CONCURRENCY MANAGEMENT

This is the most important business feature.

Scenario:

Multiple users try to book the same seat simultaneously.

Only one booking should successfully confirm that seat.

Implement:

Show-wise seat inventory.
Redis temporary locking.
Configurable TTL.
Lock ownership verification.
Atomic multi-seat reservation.
PostgreSQL conditional updates.
Database row-level locking.
Optimistic locking using @Version.
Pessimistic locking where appropriate.
Unique constraints.
Seat reservation expiration.
Seat release.
Reservation renewal only under controlled conditions.
Concurrent booking tests.

Important rules:

Redis is used for temporary reservation coordination.
Redis must not be the sole source of truth for permanent seat allocation.
PostgreSQL must enforce final booking consistency.
Lock release must verify ownership.
Multi-seat reservations must be atomic.
A user must not confirm a booking after their reservation expires.
Database constraints must prevent duplicate confirmed seat allocation.
Handle Redis restart and key expiration safely.
Avoid race conditions between expiration and payment confirmation.
Design recovery for uncertain reservation states.

Provide detailed Java implementation.

Write integration tests that simulate many concurrent users trying to reserve the same seat.

Verify that only one user can successfully confirm a particular show seat.

11. SEAT STATE MACHINE

Implement the following seat states:

AVAILABLE
LOCKED
BOOKED
RELEASED

Define allowed state transitions.

Use appropriate validation to prevent invalid transitions.

Temporary reservation expiry should release inventory only when the reservation still belongs to the expected lock owner and reservation version.

Do not let an old expiration event release a newer reservation.

12. BOOKING SERVICE

Implement the booking lifecycle.

Booking states:

PENDING
CONFIRMED
FAILED
CANCELLED
EXPIRED
REFUND_PENDING
REFUNDED

Implement:

Booking creation.
Booking validation.
Seat reservation verification.
Booking confirmation.
Booking expiration.
Booking cancellation.
Booking history.
Booking status API.

Use an explicit state transition model.

Prevent invalid state changes.

Implement idempotency for booking creation.

13. PAYMENT SERVICE

Implement payment processing with a sandbox provider or simulated payment gateway.

Include:

Payment initiation.
Payment status.
Payment success.
Payment failure.
Payment timeout.
Duplicate webhook handling.
Webhook signature verification.
Refund processing.
Payment reconciliation.

Use idempotency keys.

Never assume a network timeout means payment failure.

If payment outcome is uncertain, use a PENDING or UNKNOWN state and reconcile with the provider.

Never confirm a booking based only on a client-side payment success response.

Validate provider webhook signatures and verify payment references.

14. SAGA PATTERN

Implement Saga orchestration for booking and payment.

Workflow:

Reserve seats.
Create pending booking.
Initiate payment.
Process payment result.
Verify reservation ownership and validity.
Confirm booking.
Permanently allocate seats.
Publish booking confirmation event.

Compensating actions:

Release reserved seats.
Expire pending booking.
Cancel booking.
Refund captured payment when required.

Handle compensation failures.

Support retryable and manual reconciliation states.

Explain:

Saga orchestration.
Saga choreography.
Local transactions.
Compensating transactions.
Eventual consistency.

Do not treat a distributed Saga as one ACID database transaction.

15. KAFKA EVENT-DRIVEN ARCHITECTURE

Create these topics:

booking.created
booking.confirmed
booking.cancelled
booking.expired
payment.initiated
payment.success
payment.failed
seat.locked
seat.released
notification.requested

For every topic document:

Producer.
Consumer.
Event schema.
Event version.
Partition key.
Consumer group.
Retry strategy.
DLQ strategy.
Retention policy.

Use:

KafkaTemplate.
@KafkaListener.
Event ID.
Event timestamp.
Aggregate ID.
Schema version.
Idempotent consumers.
Transactional Outbox.
Retry topics.
Dead Letter Topics.

Use transaction or aggregate IDs as partition keys according to the ordering requirement.

Do not assume Kafka guarantees exactly-once processing across external databases.

Consumers must be safe against duplicate event delivery.

Acknowledge messages only after successful processing and durable state changes.

Document offset management and retry behavior.

16. TRANSACTIONAL OUTBOX PATTERN

Implement the Outbox Pattern for reliable event publishing.

Rules:

Save business data and outbox event in the same local database transaction.
Use a separate publisher or CDC-based relay.
Publish pending events to Kafka.
Mark successfully published events.
Retry transient failures.
Prevent duplicate consumer processing.
Monitor unpublished events.

Do not publish important business events directly from inside a database transaction and assume both operations are atomic.

17. REST API STANDARDS

Use REST conventions.

Provide APIs for:

User
POST /api/v1/users/register
POST /api/v1/users/login
GET /api/v1/users/me
Movies
GET /api/v1/movies
GET /api/v1/movies/{id}
POST /api/v1/movies
PUT /api/v1/movies/{id}
Theatres
GET /api/v1/theatres
GET /api/v1/theatres/{id}
POST /api/v1/theatres
Shows
GET /api/v1/shows
GET /api/v1/shows/{id}
POST /api/v1/shows
Inventory
GET /api/v1/shows/{showId}/seats
POST /api/v1/seat-locks
DELETE /api/v1/seat-locks/{lockId}
Booking
POST /api/v1/bookings
GET /api/v1/bookings/{id}
GET /api/v1/bookings
POST /api/v1/bookings/{id}/cancel
Payment
POST /api/v1/payments
GET /api/v1/payments/{id}
POST /api/v1/payments/webhooks
POST /api/v1/payments/{id}/refunds

For every API document:

Method.
URL.
Headers.
Request DTO.
Response DTO.
Status code.
Validation.
Error cases.

Use:

Jakarta Bean Validation.
@RestControllerAdvice.
Pagination.
Sorting.
Filtering.
DTO mapping.
OpenAPI documentation.
Consistent error response format.
18. REDIS DESIGN

Use Redis for:

Temporary seat locks.
Movie caching.
Theatre caching.
Show information caching.
Search result caching.
Rate limiting.

Implement:

TTL.
Cache-aside.
Cache invalidation.
Distributed lock ownership.
Atomic Redis operations.
Cache stampede protection.
Redis failure handling.

Use safe atomic scripts or equivalent operations for acquiring and releasing locks.

Never delete a lock without verifying its ownership.

Do not rely on cache values for permanent booking confirmation.

19. ELASTICSEARCH DESIGN

Use Elasticsearch for:

Movie title search.
City-based theatre search.
Language filtering.
Genre filtering.
Movie metadata search.
Theatre discovery.

Define how movie and theatre updates reach Elasticsearch.

Use asynchronous indexing events.

Handle indexing failures and eventual consistency.

Provide pagination and sorting.

20. SECURITY

Implement:

Spring Security.
JWT authentication.
Access and refresh token handling.
Role-based access control.
CUSTOMER role.
ADMIN role.
Password hashing.
Service-to-service authentication.
Account ownership checks.
Secure payment webhooks.
HTTPS assumptions.
Secrets management.
Rate limiting.
Sensitive data masking.

Do not store plaintext passwords.

Never commit credentials, API keys or secrets.

21. RESILIENCE

Use Resilience4j.

Implement:

Circuit Breaker.
Retry.
Rate Limiter.
Bulkhead.
Time Limiter.

Use timeouts for remote service calls.

Apply retries only when the operation is safe to retry.

Provide appropriate fallback behavior.

Never return fake booking success when a critical dependency is unavailable.

22. PERFORMANCE AND SCALABILITY

Optimize:

Database indexes.
SQL queries.
Connection pooling.
Pagination.
Redis caching.
Kafka partitioning.
Consumer scaling.
Horizontal service scaling.
Read replicas where appropriate.

Explain how the platform could handle high demand during major movie releases.

Discuss:

10,000 concurrent users.
100,000 users searching for a popular movie.
High contention on a popular show.
Kafka consumer lag.
Database connection exhaustion.
Redis bottlenecks.

Treat these numbers as load-testing scenarios, not guaranteed system capacity.

23. TESTING STANDARDS

Every service must have tests.

Use:

JUnit 5.
Mockito.
MockMvc.
Testcontainers.
PostgreSQL integration tests.
Kafka integration tests.
Redis integration tests.

Test:

Valid requests.
Invalid requests.
Unauthorized requests.
Duplicate requests.
Concurrent seat reservations.
Payment failure.
Payment timeout.
Duplicate webhook.
Kafka retry.
DLQ processing.
Seat expiration.
Booking cancellation.
Refund handling.

Critical requirement:

Create concurrency tests proving that the same show seat cannot be confirmed for multiple bookings.

Do not rely only on unit tests for concurrency guarantees.

24. DOCKER AND KUBERNETES

Create Dockerfiles for all microservices.

Create Docker Compose for local development.

Include:

PostgreSQL.
Redis.
Kafka.
Elasticsearch.
All application services.

Create Kubernetes resources:

Deployment.
Service.
ConfigMap.
Secret.
Horizontal Pod Autoscaler.
Liveness probe.
Readiness probe.
Resource requests.
Resource limits.

Never hardcode production secrets in Kubernetes manifests.

25. MONITORING AND OBSERVABILITY

Implement:

Spring Boot Actuator.
Prometheus.
Grafana.
OpenTelemetry.
Jaeger.
Centralized logging.

Monitor:

API latency.
HTTP error rate.
Request throughput.
Kafka consumer lag.
Failed payment count.
Seat lock conflicts.
Booking confirmation rate.
Database connection pool.
Redis latency.
Outbox backlog.

Use correlation IDs and distributed traces.

Never log passwords, JWTs, payment secrets or sensitive personal data.

26. JAVA CODING STANDARDS

Follow these rules:

Use meaningful class names.
Use meaningful method names.
Use constructor injection.
Avoid field injection.
Keep methods small and focused.
Avoid duplicate code.
Use proper exception types.
Use immutable DTOs where possible.
Avoid unnecessary static methods.
Avoid unnecessary design patterns.
Avoid god classes.
Avoid business logic in controllers.
Avoid exposing entities through APIs.
Avoid broad catch(Exception) blocks without proper handling.
Use BigDecimal for monetary calculations.
Use UTC for timestamps.
Use explicit transaction boundaries.
Avoid unnecessary database calls.
Handle N+1 query problems.
Avoid unbounded thread creation.
Use proper logging levels.

Follow SOLID and clean code principles.

27. DEVELOPMENT WORKFLOW

Work in phases.

Phase 1: Architecture
HLD.
LLD.
Mermaid diagrams.
Service responsibilities.
Database ownership.
API contracts.
Kafka event contracts.
Phase 2: Project Initialization
Maven parent project.
Dependency management.
Common configuration.
Docker Compose.
PostgreSQL.
Redis.
Kafka.
API Gateway.
Phase 3: Basic Services
User Service.
Movie Service.
Theatre Service.
Show Service.
Phase 4: Inventory
Seat inventory.
Redis locks.
Database concurrency.
Reservation expiry.
Phase 5: Booking
Booking lifecycle.
Idempotency.
Booking state transitions.
Phase 6: Payment
Payment sandbox.
Webhooks.
Refunds.
Reconciliation.
Phase 7: Event-Driven Architecture
Kafka producers.
Kafka consumers.
Outbox.
Saga.
Retry.
DLQ.
Phase 8: Advanced Features
Elasticsearch.
Redis caching.
Resilience4j.
Notifications.
QR tickets.
Phase 9: Production Readiness
Automated testing.
Performance testing.
Docker.
Kubernetes.
Monitoring.
Distributed tracing.
CI/CD.

Do not skip phases.

28. CODEX EXECUTION RULES

Before changing code:

Inspect the existing repository.
Read AGENTS.md.
Understand the current architecture.
Check existing modules.
Avoid unnecessary rewrites.

While implementing:

Work on one logical feature at a time.
Keep changes focused.
Do not generate all services in one operation.
Follow existing naming conventions.
Update documentation.
Add tests.
Run Maven compilation.
Run relevant tests.
Fix errors before completing the task.

After implementation, report:

Files created.
Files modified.
Architecture decisions.
Dependencies added.
Database migrations.
APIs created.
Tests executed.
Test results.
Known limitations.
Next recommended task.

Never claim tests passed without actually running them.

Never claim production readiness without the necessary tests and verification.

Do not remove existing code without a valid reason.

Do not introduce major architecture changes without explaining the trade-offs and asking for approval.

29. INTERVIEW PREPARATION

After every major module, provide interview questions suitable for a Java developer with 4 years of experience.

Cover:

Java
HashMap internals.
ConcurrentHashMap.
Collections.
Multithreading.
ExecutorService.
CompletableFuture.
JVM.
Garbage Collection.
Spring Boot
Dependency Injection.
Bean Lifecycle.
@Transactional.
Transaction Propagation.
Spring Security.
Hibernate.
N+1 queries.
Lazy vs Eager loading.
Microservices
API Gateway.
Service Discovery.
Circuit Breaker.
Saga.
Outbox.
Eventual Consistency.
Distributed Tracing.
Kafka
Topics.
Partitions.
Consumer Groups.
Offset management.
Message ordering.
Retry.
DLQ.
Idempotency.
System Design
Seat locking.
Double booking prevention.
High traffic.
Payment failure.
Distributed transactions.
Database scaling.
Cache invalidation.

Provide practical answers connected to this project.

30. DOCUMENTATION REQUIREMENTS

Maintain:

README.md
HLD.md
LLD.md
architecture.md
database-design.md
api-specification.md
kafka-event-design.md
sequence-diagrams.md
architecture decision records.

Keep documentation synchronized with implementation.

Include local setup instructions and commands.

Document how to run tests and start services.

31. FINAL DEFINITION OF DONE

The project is complete only when:

All required microservices exist.
Services compile successfully.
APIs are implemented.
Database migrations work.
Security is implemented.
Seat reservation is concurrency-safe.
Duplicate booking is prevented.
Payment failures are handled.
Kafka event processing works.
Outbox Pattern is implemented.
Saga recovery is implemented.
Automated tests pass.
Docker setup works.
Monitoring is configured.
Documentation is complete.

The final system must be explainable in a technical interview.

32. STARTING INSTRUCTIONS

START BY ANALYZING THE REPOSITORY.

Then:

Read this AGENTS.md.
Prepare the complete system architecture.
Create HLD.md.
Create LLD.md.
Create Mermaid diagrams.
Create database ownership documentation.
Create API specifications.
Create Kafka event specifications.
Identify architectural risks.
Present the proposed architecture for review.

Do not start generating all microservices immediately.

Do not skip architectural planning.

Wait for architecture approval before implementing Phase 1.

Your goal is not just to generate code.

Your goal is to build a real-world, industry-level Java Spring Boot microservices project that a 4-year experienced Java developer can confidently explain in product-based and service-based company interviews.