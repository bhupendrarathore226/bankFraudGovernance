# Mortgage Fraud Detection and Response System

**Version:** 1.5.0  
**Framework:** .NET 8 (ASP.NET Core Web API) + PySpark / Azure Databricks  
**Architecture:** Clean Architecture + CQRS + Outbox Pattern + Medallion Data Pipeline  
**Last updated:** April 12, 2026  
**Build status:** ✅ 0 errors · 0 warnings

---

## Table of Contents

### Part 1 — .NET 8 API

1. [System Overview](#1-system-overview)
2. [Solution Structure](#2-solution-structure)
3. [Project Dependencies](#3-project-dependencies)
4. [Architecture Deep Dive](#4-architecture-deep-dive)
   - 4.1 [Domain Layer](#41-domain-layer)
   - 4.2 [Contracts Layer](#42-contracts-layer)
   - 4.3 [Application Layer](#43-application-layer)
   - 4.4 [Infrastructure Layer](#44-infrastructure-layer)
   - 4.5 [API Layer](#45-api-layer)
5. [Fraud Detection Pipeline](#5-fraud-detection-pipeline)
   - 5.1 [Real-Time Rules Engine](#51-real-time-rules-engine)
   - 5.2 [Combined Risk Scorer](#52-combined-risk-scorer)
   - 5.3 [ML Score Integration (Redis)](#53-ml-score-integration-redis)
6. [Outbox Pattern](#6-outbox-pattern)
7. [Polly Resilience Policies](#7-polly-resilience-policies)
8. [Security Design](#8-security-design)
9. [API Reference](#9-api-reference)
   - 9.1 [v1 Endpoints](#91-v1-endpoints-rules-based)
   - 9.2 [v2 Endpoints](#92-v2-endpoints-rules--ml)
10. [Configuration Reference](#10-configuration-reference)
11. [Database Schema](#11-database-schema)
12. [Local Development Setup](#12-local-development-setup)
13. [EF Core Migrations](#13-ef-core-migrations)
14. [Adding a New Fraud Rule](#14-adding-a-new-fraud-rule)
15. [Extending the API with a New Version](#15-extending-the-api-with-a-new-version)
16. [Logging and Observability](#16-logging-and-observability)
17. [Health Checks](#17-health-checks)
18. [Known Constraints and Trade-offs](#18-known-constraints-and-trade-offs)
19. [NuGet Package Inventory](#19-nuget-package-inventory)
20. [Changelog](#20-changelog)

### Part 2 — Databricks Medallion Pipeline

21. [Pipeline Architecture Overview](#21-pipeline-architecture-overview)
22. [Notebook Descriptions](#22-notebook-descriptions)
23. [Delta Lake Table Schemas](#23-delta-lake-table-schemas)
24. [Scheduling Recommendations](#24-scheduling-recommendations)
25. [Databricks Secret Scope Setup](#25-databricks-secret-scope-setup)
26. [MLflow Model Registry Usage](#26-mlflow-model-registry-usage)
27. [ADLS Gen2 Mount Points](#27-adls-gen2-mount-points)

### Part 3 — Delta Table DDL (SQL)

28. [DDL File Structure](#28-ddl-file-structure)
29. [How to Apply the DDL](#29-how-to-apply-the-ddl)
30. [Table Lineage and Dependency Diagram](#30-table-lineage-and-dependency-diagram)
31. [Column Naming Conventions](#31-column-naming-conventions)
32. [TBLPROPERTIES Reference](#32-tblproperties-reference)

### Part 4 — Fraud Detection SQL Queries

33. [Query Catalog](#33-query-catalog)
34. [Query Documentation](#34-query-documentation)
35. [Query Execution Guide](#35-query-execution-guide)

### Part 5 — Integration Code

36. [Typed Databricks SQL Client API](#36-typed-databricks-sql-client-api)
37. [Redis Score Writer Module](#37-redis-score-writer-module)
38. [Azure Functions CDF Webhook](#38-azure-functions-cdf-webhook)

### Part 6 — Testing

39. [Unit Test Coverage](#39-unit-test-coverage)
40. [Integration Test Coverage](#40-integration-test-coverage)
41. [Running the Tests](#41-running-the-tests)

---

## 1. System Overview

This system provides **real-time mortgage fraud detection** at application submission time, combined with **asynchronous ML-powered scoring** from Azure Databricks. It handles:

- Synchronous real-time fraud rules evaluation on every POST
- Asynchronous ML score consultation via Redis cache (scores written by Databricks batch job)
- Event-driven downstream integration via Azure Service Bus using the Outbox pattern
- Full audit trail for every application lifecycle event
- Analytics queries against Databricks Gold Delta Lake tables

### High-Level Data Flow

```
HTTP POST /api/v2/applications
        │
        ▼
┌───────────────────────────────────────────────────────────┐
│  MortgageApplicationController                            │
│  ① Hash raw SSN via HMAC-SHA256 (Key Vault key)          │
│  ② Build SubmitMortgageApplicationCommand                 │
└──────────────────────┬────────────────────────────────────┘
                       │  MediatR
                       ▼
┌───────────────────────────────────────────────────────────┐
│  SubmitMortgageApplicationCommandHandler                  │
│  ① Run 4 fraud rules in parallel (Task.WhenAll)          │
│  ② Check Redis for ML score (TTL 15 min)                 │
│  ③ Score: rules × 40% + ML × 60%  (or 100% rules)       │
│  ④ Persist Application + FraudDecision + OutboxMessage   │
│     in a single EF Core transaction                       │
└──────────────────────┬────────────────────────────────────┘
                       │
          ┌────────────┴──────────────┐
          ▼                           ▼
   SQL Server DB              Response → caller
   (4 tables)
          │
          ▼ (every 5s)
┌─────────────────────────────┐
│  OutboxRelayService          │
│  Polls unprocessed messages  │
│  Publishes → Azure Service Bus│
│  Marks processed / failed    │
└─────────────────────────────┘

            Databricks batch job (async)
            Writes ML scores → Redis
            Writes patterns → Delta Gold
```

---

## 2. Solution Structure

```
MortgageFraudDetection.sln
│
src/
├── MortgageFraud.Domain/            ← Core business logic, no external dependencies
│   ├── DomainEvents/
│   │   ├── IDomainEvent.cs
│   │   ├── MortgageApplicationSubmittedEvent.cs
│   │   └── FraudDetectedEvent.cs
│   ├── Entities/
│   │   ├── MortgageApplication.cs   ← Aggregate root
│   │   ├── OutboxMessage.cs
│   │   ├── AuditTrailEntry.cs
│   │   └── FraudDecisionRecord.cs
│   └── ValueObjects/
│       ├── GeoLocation.cs
│       ├── RiskBand.cs              ← Enum: Low / Medium / High
│       ├── RuleResult.cs
│       ├── RulesEngineResult.cs
│       └── FraudDecision.cs
│
├── MortgageFraud.Contracts/         ← HTTP request/response DTOs, no logic
│   ├── Requests/
│   │   └── SubmitApplicationRequest.cs
│   └── Responses/
│       ├── FraudDecisionResponse.cs
│       ├── FraudScoreResponse.cs
│       ├── AuditTrailResponse.cs
│       ├── HighRiskPatternResponse.cs
│       ├── VelocityReportResponse.cs
│       └── ApiErrorResponse.cs
│
├── MortgageFraud.Application/       ← Use cases, rules, scoring (no HTTP, no DB, no Redis)
│   ├── Abstractions/                ← Interfaces consumed by Application and impl by Infrastructure
│   │   ├── IMortgageApplicationRepository.cs
│   │   ├── IOutboxRepository.cs
│   │   ├── IAuditTrailRepository.cs
│   │   ├── IFraudDecisionRepository.cs
│   │   ├── IUnitOfWork.cs
│   │   ├── IFraudScoreCache.cs
│   │   ├── IEventPublisher.cs
│   │   ├── ISsnHashingService.cs
│   │   └── IDatabricksSqlClient.cs
│   ├── Behaviours/
│   │   ├── ValidationBehaviour.cs   ← MediatR pipeline: runs FluentValidation
│   │   └── LoggingBehaviour.cs      ← MediatR pipeline: timing + structured log
│   ├── Commands/
│   │   ├── SubmitMortgageApplicationCommand.cs
│   │   ├── SubmitMortgageApplicationCommandHandler.cs
│   │   └── SubmitMortgageApplicationValidator.cs
│   ├── Exceptions/
│   │   └── ApplicationValidationException.cs
│   ├── FraudRules/
│   │   ├── FraudRuleContext.cs      ← Immutable context (hashed PII only)
│   │   ├── IFraudRule.cs
│   │   ├── IRealTimeFraudRulesEngine.cs
│   │   ├── RealTimeFraudRulesEngine.cs
│   │   └── Rules/
│   │       ├── VelocityCheckRule.cs
│   │       ├── DuplicateSSNCheckRule.cs
│   │       ├── GeoAnomalyCheckRule.cs
│   │       └── IncomeAnomalyCheckRule.cs
│   ├── Queries/
│   │   ├── GetFraudScoreQuery.cs + Handler
│   │   ├── GetAuditTrailQuery.cs + Handler
│   │   ├── GetHighRiskPatternsQuery.cs + Handler
│   │   └── GetVelocityReportQuery.cs + Handler
│   ├── Scoring/
│   │   ├── ICombinedRiskScorer.cs
│   │   └── CombinedRiskScorer.cs
│   └── DependencyInjection.cs
│
├── MortgageFraud.Infrastructure/    ← All external I/O implementations
│   ├── Cache/
│   │   └── RedisFraudScoreCache.cs
│   ├── Http/
│   │   └── DatabricksSqlClient.cs
│   ├── Messaging/
│   │   ├── ServiceBusEventPublisher.cs
│   │   └── OutboxRelayService.cs    ← IHostedService
│   ├── Persistence/
│   │   ├── ApplicationDbContext.cs  ← Also implements IUnitOfWork
│   │   ├── Configurations/          ← EF Core IEntityTypeConfiguration
│   │   │   ├── MortgageApplicationConfiguration.cs
│   │   │   ├── OutboxMessageConfiguration.cs
│   │   │   └── EntityConfigurations.cs (Audit + FraudDecision)
│   │   └── Repositories/
│   │       ├── MortgageApplicationRepository.cs
│   │       ├── OutboxRepository.cs
│   │       └── FraudDecisionRepository.cs (also contains AuditTrailRepository)
│   ├── Security/
│   │   ├── SsnHashingService.cs
│   │   └── DatabricksTokenProvider.cs
│   └── DependencyInjection.cs
│
└── MortgageFraud.API/               ← Presentation layer only
    ├── Controllers/
    │   ├── v1/
    │   │   └── MortgageApplicationController.cs
    │   └── v2/
    │       ├── MortgageApplicationController.cs
    │       └── FraudAnalyticsController.cs
    ├── Middleware/
    │   ├── ExceptionHandlingMiddleware.cs
    │   └── LoggingSanitizerMiddleware.cs
    ├── Program.cs
    ├── appsettings.json
    └── appsettings.Development.json
```

---

## 3. Project Dependencies

```
MortgageFraud.API
    ├── → MortgageFraud.Application
    ├── → MortgageFraud.Infrastructure
    └── → MortgageFraud.Contracts

MortgageFraud.Infrastructure
    ├── → MortgageFraud.Application  (implements its interfaces)
    └── → MortgageFraud.Domain

MortgageFraud.Application
    ├── → MortgageFraud.Domain
    └── → MortgageFraud.Contracts

MortgageFraud.Domain         ← NO project references
MortgageFraud.Contracts      ← NO project references
```

**Dependency rule:** Domain and Contracts have zero external project references. Application depends only inward (Domain + Contracts). The outer layers wire everything together. This ensures the core business logic is never coupled to infrastructure concerns.

---

## 4. Architecture Deep Dive

### 4.1 Domain Layer

**`MortgageApplication`** — Aggregate root. All mutation is via factory method `Create(...)` and `ApplyFraudDecision(riskBand)`. EF Core uses a private parameterless constructor. Domain events are collected in `_domainEvents` and cleared after the handler dispatches them.

```csharp
var app = MortgageApplication.Create(applicantId, ssnHash, fullName,
    income, address, loanAmount, timestamp, geoLocation);
// Raises: MortgageApplicationSubmittedEvent

app.ApplyFraudDecision(RiskBand.High);
// Raises: FraudDetectedEvent, sets Status = FlaggedForReview
```

**`GeoLocation`** — Immutable value object. Validates lat (-90..90), lng (-180..180), and enforces 2-character ISO 3166-1 alpha-2 country codes on construction.

**`FraudDecision`** — Immutable record returned by `CombinedRiskScorer`. Contains `RiskBand`, `FinalScore` (0.0–1.0), `Explanation`, `RequiresManualReview`, and `IsMlScorePending`.

**`OutboxMessage`** — Entity with two terminal methods: `MarkProcessed()` sets `ProcessedAt = UtcNow`. `MarkFailed(error)` stores the error string (truncated to 2000 chars) without setting `ProcessedAt` so the next poll will retry.

---

### 4.2 Contracts Layer

Pure DTO project with `System.ComponentModel.DataAnnotations` only — no business logic. Contains `[Required]`, `[MaxLength]`, `[Range]` attributes on request models.

> **Rule for maintainers:** Never add `using MortgageFraud.Domain` references here. Contracts must remain serialisation-format agnostic.

---

### 4.3 Application Layer

**CQRS separation:**
- Commands mutate state: `SubmitMortgageApplicationCommand`
- Queries are read-only: `GetFraudScoreQuery`, `GetAuditTrailQuery`, `GetHighRiskPatternsQuery`, `GetVelocityReportQuery`
- Both are dispatched through MediatR

**MediatR Pipeline (in order of execution):**

```
Request
  → LoggingBehaviour       (logs entry + exit timing; no PII)
  → ValidationBehaviour    (runs all IValidator<TRequest>; throws ApplicationValidationException on failure)
  → Handler
```

**`SubmitMortgageApplicationCommandHandler` — 5-step pipeline:**

| Step | What happens |
|------|-------------|
| 1 | Domain entity `MortgageApplication` created (validation already done by pipeline) |
| 2 | Fraud rules run via `IRealTimeFraudRulesEngine.EvaluateAsync()` — all 4 rules executed in parallel |
| 3 | Redis checked for ML score via `IFraudScoreCache.GetMlScoreAsync()` — returns `null` on miss or Redis down |
| 4 | `CombinedRiskScorer.Score()` produces `FraudDecision` |
| 5 | `MortgageApplication` + `FraudDecisionRecord` + `OutboxMessage` saved in one EF Core `SaveChangesAsync()` |

**`SubmitMortgageApplicationValidator` — FluentValidation rules:**
- `SsnHash`: must be exactly 64 characters (HMAC-SHA256 hex)
- `LoanAmount`: must be `> 0`
- `Income`: must be `>= 0`
- `SubmissionTimestamp`: must not be more than 5 minutes in the future
- `CountryCode`: exactly 2 characters

---

### 4.4 Infrastructure Layer

#### Persistence — `ApplicationDbContext`

Implements both `DbContext` and `IUnitOfWork`. The single `SaveChangesAsync()` call commits all pending EF Core change tracking in one implicit SQL transaction — this is how the Application + Decision + Outbox message are atomically written.

**EF Core configuration highlights:**
- `GeoLocation` is mapped as an **owned entity** (no separate table): columns `GeoLatitude`, `GeoLongitude`, `GeoCountryCode`
- `OutboxMessages` has a **partial index** on `[ProcessedAt] IS NULL` for fast polling queries
- `ApplicationStatus` and `RiskBand` enums stored as `nvarchar` strings for readability in the DB

#### Redis — `RedisFraudScoreCache`

**Cache key pattern:** `fraud:mlscore:{ssnHash}` (full 64-char hex digest)  
**Default TTL:** 15 minutes (set by Databricks batch job; also configurable via `SetMlScoreAsync`)  
**Failure strategy:** Any `RedisException`, `RedisTimeoutException`, or `RedisConnectionException` is caught, logged as `Warning`, and `null` is returned — the system continues with rules-only scoring.

#### Databricks HTTP Client — `DatabricksSqlClient`

Uses the **Databricks SQL Statement Execution API v2** (`POST /api/2.0/sql/statements`). Flow:

1. Acquire AAD token via `DatabricksTokenProvider`
2. POST statement with `wait_timeout=30s`, `on_wait_timeout=CONTINUE`
3. If status is not terminal, poll `GET /api/2.0/sql/statements/{id}` every `PollingIntervalMs` (default 500ms) up to `MaxPollAttempts` (default 60 = 30 seconds)
4. Map `data_array` rows to `IReadOnlyDictionary<string, object?>` using column names from the schema manifest

**All SQL uses named parameters** (`:paramName`) to prevent injection.

#### Databricks Token Provider — `DatabricksTokenProvider`

- Uses `DefaultAzureCredential` (Managed Identity in production)
- Databricks AAD resource scope: `2ff814a6-3304-4ab8-85cb-cd0e6f879c1d/.default`
- Token is cached in-memory. Proactively refreshed when expiry is within 5 minutes
- Thread-safe via `SemaphoreSlim` double-check pattern

#### SSN Hashing — `SsnHashingService`

- Fetches HMAC key from Azure Key Vault (secret name configurable via `KeyVault:SsnHmacSecretName`)
- Key is cached in memory after first load using `SemaphoreSlim` double-check
- `IDisposable`: calls `CryptographicOperations.ZeroMemory()` to zero out key bytes from memory on dispose
- The HMAC is **deterministic** — the same raw SSN will always produce the same hex digest, enabling deduplication across applications

#### Azure Service Bus — `ServiceBusEventPublisher`

- Authenticated via `DefaultAzureCredential` (Managed Identity)
- Each message gets a unique `MessageId = Guid.NewGuid()` and `ApplicationProperties["EventType"]`
- **Not called directly by command handlers** — only called by `OutboxRelayService`

#### Outbox Relay — `OutboxRelayService`

- `BackgroundService` using `PeriodicTimer` (5-second interval)
- Fetches up to 20 unprocessed messages per batch ordered by `CreatedAt ASC`
- On publish success: `MarkProcessed()`, then `SaveChangesAsync()`
- On publish failure: logs `Warning`, calls `MarkFailed(error)`, moves to next message — no inline retry
- If `SaveChangesAsync` fails after batch: logs `Error` — messages remain unprocessed and will be retried next cycle

---

### 4.5 API Layer

**Controllers follow this pattern:**
1. Controller hashes the raw SSN immediately at the boundary (`ISsnHashingService.HashAsync`)
2. Constructs and dispatches a MediatR command/query
3. Maps the result to a contract DTO
4. Returns an appropriate HTTP status code

**Middleware pipeline order (top to bottom):**

```
ExceptionHandlingMiddleware   ← first: catches all unhandled exceptions
LoggingSanitizerMiddleware    ← second: structured log with PII redaction
HTTPS Redirection
CORS
Authentication (JWT/AAD)
Authorization
Controllers
```

---

## 5. Fraud Detection Pipeline

### 5.1 Real-Time Rules Engine

All rules implement `IFraudRule` and are registered as `IEnumerable<IFraudRule>` in DI. `RealTimeFraudRulesEngine` runs them **all in parallel** using `Task.WhenAll`, so rule latency is bounded by the slowest individual rule, not their sum.

If any individual rule throws an unhandled exception, it is caught, logged as `Error`, and treated as **non-triggered** (zero contribution) — the remaining rules still apply. This prevents a single buggy rule from blocking the entire evaluation.

| Rule | Trigger condition | RiskContribution |
|------|------------------|------------------|
| `VelocityCheckRule` | > 3 applications from same SSN hash in last 10 minutes | 1.0 (HIGH) |
| `DuplicateSSNCheckRule` | Same SSN hash + same property address already exists | 1.0 (HIGH) |
| `GeoAnomalyCheckRule` | Applications from ≥ 2 different countries within last 2 hours | 1.0 (HIGH) |
| `IncomeAnomalyCheckRule` | Income < 10% of loan amount | 0.5 (MEDIUM) |

**Score normalisation:**

```
normalised_score = sum(triggered_rule.RiskContribution) / total_number_of_rules
```

Example: `DuplicateSSNCheck` (1.0) + `IncomeAnomalyCheck` (0.5) triggered out of 4 rules = `1.5 / 4 = 0.375` → `MEDIUM` band

---

### 5.2 Combined Risk Scorer

**`CombinedRiskScorer.Score(rulesResult, mlScore?)`**

| Scenario | Formula |
|----------|---------|
| ML score available in Redis | `finalScore = (rulesScore × 0.40) + (mlScore × 0.60)` |
| ML score NOT in Redis | `finalScore = rulesScore × 1.00` + `IsMlScorePending = true` |

**Risk band thresholds:**

| Score range | Band | RequiresManualReview |
|-------------|------|----------------------|
| `< 0.3` | `Low` | `false` |
| `0.3 – 0.7` | `Medium` | `true` if ML score pending |
| `> 0.7` | `High` | always `true` |

> **To change thresholds:** Update the constants `LowThreshold = 0.3` and `HighThreshold = 0.7` in `CombinedRiskScorer.cs`. Thresholds are deliberately not config-driven to prevent accidental live adjustments in production.

---

### 5.3 ML Score Integration (Redis)

The .NET API **never calls Databricks synchronously** during a fraud check. The flow is:

```
Databricks batch scoring job (runs every N minutes)
  → Reads raw applications from Bronze/Silver Delta tables
  → Scores them with registered MLflow model
  → Writes scores to Redis:  SET fraud:mlscore:{ssnHash} {score} EX 900
  → Writes aggregated patterns to Gold Delta tables

.NET API (on each request)
  → GET fraud:mlscore:{ssnHash}
  → Cache HIT  → use ML score (60% weight)
  → Cache MISS → proceed with rules only (100% weight), flag IsMlScorePending
```

This ensures the API latency is never blocked on Databricks query execution.

---

## 6. Outbox Pattern

### Why it exists

When a mortgage application is processed, an integration event must be published to Azure Service Bus **and** the application must be saved to SQL. Without the outbox pattern, a crash between these two operations would cause inconsistency (saved to DB but not published, or published but not saved).

### How it works

```
1. Command handler:
   INSERT MortgageApplication   ─┐
   INSERT FraudDecisionRecord    │  Single SQL transaction
   INSERT OutboxMessage          ─┘

2. OutboxRelayService (every 5s):
   SELECT TOP 20 FROM OutboxMessages WHERE ProcessedAt IS NULL ORDER BY CreatedAt
   FOR EACH message:
     → ServiceBusEventPublisher.PublishAsync(eventType, payload)
     → message.MarkProcessed()           ← on success
     → message.MarkFailed(errorText)     ← on failure (NO retry — next poll handles it)
   UPDATE all changed OutboxMessages
```

### Failure guarantees

| Failure scenario | Outcome |
|-----------------|---------|
| API crashes after DB write, before relay runs | Relay picks it up on next poll ✅ |
| Service Bus is temporarily down | Message stays unprocessed, retried every 5s ✅ |
| Relay publish throws, `SaveChangesAsync` succeeds | Message has `Error` set, retried next cycle ✅ |
| Relay publish throws, `SaveChangesAsync` also throws | Message stays unprocessed, retried next cycle ✅ |
| Same message published twice (relay crash mid-batch) | Consumers must implement idempotency using `MessageId` ⚠️ |

> **Idempotency note:** Service Bus consumers must handle duplicate delivery. The `MessageId` field (a UUID per send) can be used as an idempotency key on the consumer side.

---

## 7. Polly Resilience Policies

All resilience is applied to the `DatabricksSqlClient` `HttpClient` registration in `Infrastructure/DependencyInjection.cs` using `Microsoft.Extensions.Http.Resilience`.

### Retry Policy

| Setting | Value | Reason |
|---------|-------|--------|
| Max attempts | 3 | 4 total tries (1 original + 3 retries) |
| Backoff | Exponential with jitter | 2s, 4s, 8s (±random jitter) |
| Retry on | HTTP 503, HTTP 429, `HttpRequestException` | Transient errors only |
| Never retry on | HTTP 400, 422 (or any 4xx) | Client errors are not transient |

### Circuit Breaker

| Setting | Value | Reason |
|---------|-------|--------|
| Sampling window | 30 seconds | Rolling window for failure tracking |
| Minimum throughput | 5 requests | Avoids opening on low-traffic noise |
| Failure ratio to open | 50% | Opens when half of requests fail |
| Break duration | 60 seconds | Half-open probe after 60s |
| Errors tracked | HTTP 503, 429, `HttpRequestException` | Same as retry |

### ServiceBus Publisher

**No Polly retry on the publisher.** The Outbox pattern provides resilience: if a publish fails, the `OutboxMessage` remains unprocessed and the next relay cycle retries. Adding inline retry to the publisher would risk duplicate messages during partial failures.

---

## 8. Security Design

### SSN Protection

| Stage | What happens |
|-------|-------------|
| Controller receives `POST` | Raw SSN in `SubmitApplicationRequest.Ssn` |
| Controller — line 1 | `ISsnHashingService.HashAsync(request.Ssn)` → 64-char HMAC-SHA256 hex |
| Command created | `SsnHash` field — raw SSN is **never assigned to the command** |
| Application + Infrastructure | Only `SsnHash` used — raw SSN has left scope |
| Database | Only `SsnHash` stored in `MortgageApplications.SsnHash` |
| Redis | Key contains `SsnHash` only: `fraud:mlscore:{hash}` |
| Logs | `LoggingSanitizerMiddleware` redacts `ssn` query parameters; handlers never log SSN fields |

**HMAC key lifecycle:**
- Stored in Azure Key Vault (secret `ssn-hmac-key`, Base64-encoded 32-byte key)
- Fetched once at first hash request, cached in-memory in `SsnHashingService`
- Zeroed from memory via `CryptographicOperations.ZeroMemory()` on `Dispose()`

> ⚠️ **Critical:** The HMAC key must never be rotated without also rehashing all existing SSN values in the database. A key rotation requires a data migration script. Document this carefully before any rotation.

### Azure Identity

All Azure service connections use `DefaultAzureCredential`:

| Service | Auth mechanism |
|---------|---------------|
| Azure SQL Database | Managed Identity (AAD) in connection string |
| Azure Service Bus | `DefaultAzureCredential` → Managed Identity |
| Azure Key Vault | `DefaultAzureCredential` → Managed Identity |
| Azure Databricks | AAD token via `DefaultAzureCredential` (scope: `2ff814a6.../.default`) |
| Redis Cache | Access key (connection string — rotate via Key Vault secret reference in production) |

### API Authentication

- **JWT Bearer tokens** issued by Azure AD / Microsoft Entra ID
- `Authority`: configurable via `AzureAd:Authority`
- `Audience`: configurable via `AzureAd:Audience`
- `ClockSkew`: 30 seconds
- All controllers decorated with `[Authorize]`
- `FraudAnalyticsController` requires `[Authorize(Policy = "FraudAnalyst")]` — role must be `FraudAnalyst` or `Admin`

### PII Logging Rules

The following fields **must never appear in logs** anywhere in the codebase:

| Field | Redacted by |
|-------|------------|
| Raw SSN | Controller — hashed before command creation |
| `ssn` query params | `LoggingSanitizerMiddleware` |
| `income` | Never logged in handlers |
| `fullname` | Never logged in handlers |
| `dob` / `dateofbirth` | `LoggingSanitizerMiddleware` |

> **Code review rule:** PRs that add `.LogInformation(..., command.FullName)` or `.LogInformation(..., command.Income)` must be rejected.

---

## 9. API Reference

### Authentication

All endpoints require a valid AAD JWT Bearer token:

```
Authorization: Bearer <token>
```

### 9.1 v1 Endpoints (Rules-based)

#### POST `/api/v1/applications`

Submit a mortgage application. Returns a fraud decision based on rules only (no ML score in v1).

**Request body:**

```json
{
  "applicantId": "APPL-001",
  "ssn": "123-45-6789",
  "fullName": "Jane Smith",
  "income": 95000.00,
  "propertyAddress": "123 Main St, Austin TX 78701",
  "loanAmount": 450000.00,
  "submissionTimestamp": "2026-04-12T10:30:00Z",
  "latitude": 30.2672,
  "longitude": -97.7431,
  "countryCode": "US"
}
```

**Response 201:**

```json
{
  "applicationId": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
  "riskBand": "Low",
  "finalScore": 0.0,
  "explanation": "Rules score: 0.0000 (weight 100%). Final combined score: 0.0000.",
  "requiresManualReview": false,
  "isMlScorePending": true,
  "triggeredRules": []
}
```

**Response 422** (validation failure):

```json
{
  "traceId": "0HN3...",
  "statusCode": 422,
  "title": "Validation failed.",
  "detail": "One or more validation errors occurred.",
  "validationErrors": {
    "LoanAmount": ["LoanAmount must be positive."],
    "SsnHash": ["SSN hash must be a 64-character HMAC-SHA256 hex digest."]
  }
}
```

---

#### GET `/api/v1/applications/{id}/fraud-score`

Retrieve the persisted fraud decision for an application.

**Response 200:**

```json
{
  "applicationId": "3fa85f64-...",
  "riskBand": "Medium",
  "finalScore": 0.42,
  "requiresManualReview": true,
  "isMlScorePending": false,
  "explanation": "Rules score: 0.1250 (weight 40%). ML score: 0.6200 (weight 60%). Final combined score: 0.4220.",
  "decisionTimestamp": "2026-04-12T10:30:01Z"
}
```

---

#### GET `/api/v1/applications/{id}/audit-trail`

Retrieve the ordered audit trail for an application.

**Response 200:**

```json
{
  "applicationId": "3fa85f64-...",
  "entries": [
    {
      "id": "a1b2c3...",
      "eventType": "FraudEvaluationCompleted",
      "eventData": "{\"RulesScore\":0.125,...}",
      "actor": "System.FraudEvaluationPipeline",
      "occurredAt": "2026-04-12T10:30:01Z"
    }
  ]
}
```

---

### 9.2 v2 Endpoints (Rules + ML)

#### POST `/api/v2/applications`

Identical request body to v1. Response adds `isMlScorePending` prominently and includes ML-weighted score when available.

#### GET `/api/v2/applications/{id}/fraud-score`

Same as v1.

#### GET `/api/v2/applications/{id}/audit-trail`

Same as v1.

#### GET `/api/v2/analytics/high-risk-patterns?limit=50`

Queries `gold.high_risk_patterns` Delta table via Databricks SQL.  
Requires `FraudAnalyst` or `Admin` role.

**Response 200:**

```json
{
  "patterns": [
    {
      "patternId": "PAT-001",
      "patternType": "VelocityBurst",
      "occurrenceCount": 47,
      "riskScore": 0.94,
      "detectedAt": "2026-04-12T09:00:00Z",
      "description": "47 applications from same SSN hash within 30 minutes"
    }
  ],
  "generatedAt": "2026-04-12T10:30:00Z"
}
```

#### GET `/api/v2/analytics/velocity-report?windowMinutes=60&limit=100`

Queries `gold.velocity_metrics` Delta table via Databricks SQL.  
Requires `FraudAnalyst` or `Admin` role.

**Response 200:**

```json
{
  "metrics": [
    {
      "ssnHashPrefix": "a3f9b2c1",
      "applicationCount": 12,
      "timeWindowMinutes": 60,
      "maxApplicationsPerHour": 12,
      "lastDetectedAt": "2026-04-12T10:15:00Z",
      "riskSeverity": "HIGH"
    }
  ],
  "generatedAt": "2026-04-12T10:30:00Z"
}
```

---

## 10. Configuration Reference

All configuration lives in `appsettings.json` (production values) and `appsettings.Development.json` (local overrides). In Azure, use App Configuration or environment variable overrides — never commit production secrets.

| Key | Description | Required |
|-----|-------------|----------|
| `ConnectionStrings:SqlServer` | Azure SQL connection string with Managed Identity auth | ✅ |
| `ConnectionStrings:Redis` | Redis connection string (host:port,password=...,ssl=True) | ✅ |
| `AzureAd:Authority` | `https://login.microsoftonline.com/{tenantId}/v2.0` | ✅ |
| `AzureAd:Audience` | `api://{clientId}` | ✅ |
| `KeyVault:Uri` | `https://{name}.vault.azure.net/` | ✅ |
| `KeyVault:SsnHmacSecretName` | Name of the Key Vault secret holding the base64 HMAC key | ✅ (default: `ssn-hmac-key`) |
| `ServiceBus:FullyQualifiedNamespace` | `{namespace}.servicebus.windows.net` | ✅ |
| `ServiceBus:TopicName` | Topic name for integration events | ✅ |
| `Databricks:Host` | Databricks workspace host (no `https://`) | ✅ |
| `Databricks:WarehouseId` | SQL warehouse ID | ✅ |
| `Databricks:PollingIntervalMs` | Statement polling interval in ms (default: 500) | ❌ |
| `Databricks:MaxPollAttempts` | Max polling attempts before timeout (default: 60 → 30s) | ❌ |
| `Cors:AllowedOrigins` | JSON array of allowed CORS origins | ❌ |

---

## 11. Database Schema

Four tables are managed by EF Core. Run migrations to create/update the schema (see Section 13).

### `MortgageApplications`

| Column | Type | Notes |
|--------|------|-------|
| `Id` | `uniqueidentifier` PK | GUID set by domain entity |
| `ApplicantId` | `nvarchar(100)` | External applicant reference |
| `SsnHash` | `nvarchar(64)` | HMAC-SHA256 hex digest |
| `FullName` | `nvarchar(200)` | |
| `Income` | `decimal(18,2)` | |
| `PropertyAddress` | `nvarchar(500)` | |
| `LoanAmount` | `decimal(18,2)` | |
| `SubmissionTimestamp` | `datetime2` | UTC |
| `GeoLatitude` | `float` | Owned GeoLocation |
| `GeoLongitude` | `float` | Owned GeoLocation |
| `GeoCountryCode` | `nvarchar(2)` | ISO 3166-1 alpha-2 |
| `Status` | `nvarchar(30)` | Pending / Processed / FlaggedForReview / Rejected |
| `CreatedAt` | `datetime2` | |
| `UpdatedAt` | `datetime2` | nullable |

**Indexes:** `IX_MortgageApplications_SsnHash`, `IX_MortgageApplications_SsnHash_SubmissionTimestamp`

---

### `OutboxMessages`

| Column | Type | Notes |
|--------|------|-------|
| `Id` | `uniqueidentifier` PK | |
| `EventType` | `nvarchar(200)` | e.g. `MortgageApplicationProcessed` |
| `Payload` | `nvarchar(max)` | JSON-serialised event |
| `CreatedAt` | `datetime2` | |
| `ProcessedAt` | `datetime2` | null = unprocessed |
| `Error` | `nvarchar(2000)` | Last relay error (nullable) |

**Indexes:** Partial index `IX_OutboxMessages_Unprocessed` on `(ProcessedAt, CreatedAt)` WHERE `ProcessedAt IS NULL`

---

### `FraudDecisionRecords`

| Column | Type | Notes |
|--------|------|-------|
| `Id` | `uniqueidentifier` PK | |
| `ApplicationId` | `uniqueidentifier` | FK to MortgageApplications (enforced by index) |
| `RiskBand` | `nvarchar(20)` | Low / Medium / High |
| `FinalScore` | `float` | 0.0–1.0 |
| `Explanation` | `nvarchar(max)` | Human-readable scoring explanation |
| `RequiresManualReview` | `bit` | |
| `IsMlScorePending` | `bit` | |
| `CreatedAt` | `datetime2` | |

**Indexes:** Unique `IX_FraudDecisionRecords_ApplicationId_Unique`

---

### `AuditTrailEntries`

| Column | Type | Notes |
|--------|------|-------|
| `Id` | `uniqueidentifier` PK | |
| `ApplicationId` | `uniqueidentifier` | |
| `EventType` | `nvarchar(200)` | e.g. `FraudEvaluationCompleted` |
| `EventData` | `nvarchar(max)` | JSON — no raw PII |
| `Actor` | `nvarchar(200)` | e.g. `System.FraudEvaluationPipeline` |
| `OccurredAt` | `datetime2` | |

**Indexes:** `IX_AuditTrailEntries_ApplicationId`

---

## 12. Local Development Setup

### Prerequisites

| Tool | Minimum version |
|------|----------------|
| .NET SDK | 8.0.x |
| SQL Server | LocalDB (included with Visual Studio) or SQL Server 2019+ |
| Redis | 7.x (Docker recommended) |
| Azure CLI | 2.x (for `az login` Managed Identity emulation) |

### Step 1 — Clone and restore

```powershell
git clone <repo-url>
cd "netCOREApi"
dotnet restore MortgageFraudDetection.sln
```

### Step 2 — Start Redis locally

```powershell
docker run -d -p 6379:6379 --name redis-local redis:7-alpine
```

### Step 3 — Configure development settings

Edit `src/MortgageFraud.API/appsettings.Development.json` and replace every `{placeholder}` with your actual dev values:

```json
{
  "ConnectionStrings": {
    "SqlServer": "Server=(localdb)\\mssqllocaldb;Database=MortgageFraudDb_Dev;Trusted_Connection=True;",
    "Redis": "localhost:6379,abortConnect=false"
  },
  "AzureAd": {
    "Authority": "https://login.microsoftonline.com/{YOUR-TENANT-ID}/v2.0",
    "Audience": "api://{YOUR-APP-CLIENT-ID}"
  },
  "KeyVault": {
    "Uri": "https://{YOUR-KEYVAULT}.vault.azure.net/"
  },
  "ServiceBus": {
    "FullyQualifiedNamespace": "{YOUR-NAMESPACE}.servicebus.windows.net",
    "TopicName": "mortgage-events-dev"
  },
  "Databricks": {
    "Host": "{YOUR-WORKSPACE}.azuredatabricks.net",
    "WarehouseId": "{YOUR-WAREHOUSE-ID}"
  }
}
```

### Step 4 — Authenticate to Azure (for Key Vault + Service Bus + Databricks)

```powershell
az login
az account set --subscription "{your-subscription-id}"
```

`DefaultAzureCredential` will use these credentials in development.

### Step 5 — Run EF Core migrations

```powershell
cd src/MortgageFraud.API
dotnet ef database update --project ../MortgageFraud.Infrastructure
```

### Step 6 — Run the API

```powershell
dotnet run --project src/MortgageFraud.API
```

Swagger UI: `https://localhost:{port}/swagger`  
Health check: `https://localhost:{port}/health`

---

## 13. EF Core Migrations

The `ApplicationDbContext` is in `MortgageFraud.Infrastructure`. The startup project providing configuration is `MortgageFraud.API`.

### Create a new migration

```powershell
dotnet ef migrations add {MigrationName} \
  --project src/MortgageFraud.Infrastructure \
  --startup-project src/MortgageFraud.API \
  --output-dir Persistence/Migrations
```

### Apply migrations to a database

```powershell
dotnet ef database update \
  --project src/MortgageFraud.Infrastructure \
  --startup-project src/MortgageFraud.API
```

### List existing migrations

```powershell
dotnet ef migrations list \
  --project src/MortgageFraud.Infrastructure \
  --startup-project src/MortgageFraud.API
```

> **Production note:** `Program.cs` calls `db.Database.MigrateAsync()` on startup. This is safe for SQL Server with idempotent migrations. If your deployment process manages migrations separately (Flyway, DbUp, etc.), remove this call and comment accordingly.

---

## 14. Adding a New Fraud Rule

Follow these exact steps to add a new rule without breaking existing behaviour:

### Step 1 — Create the rule class

Create `src/MortgageFraud.Application/FraudRules/Rules/YourNewRule.cs`:

```csharp
using MortgageFraud.Domain.ValueObjects;

namespace MortgageFraud.Application.FraudRules.Rules;

public sealed class YourNewRule : IFraudRule
{
    public string RuleName => "YourNewCheck";

    public Task<RuleResult> EvaluateAsync(FraudRuleContext context, CancellationToken cancellationToken = default)
    {
        // Your logic here. Use context.SsnHash, context.Income, context.LoanAmount, etc.
        // RiskContribution: 1.0 = HIGH, 0.5 = MEDIUM, 0.0 = not triggered
        bool triggered = /* condition */;
        double contribution = triggered ? 1.0 : 0.0;

        return Task.FromResult(new RuleResult(RuleName, triggered, contribution,
            triggered ? "Describe why it triggered." : null));
    }
}
```

If your rule needs a repository (e.g., to query existing applications), inject `IMortgageApplicationRepository`:

```csharp
public sealed class YourNewRule : IFraudRule
{
    private readonly IMortgageApplicationRepository _repository;
    public YourNewRule(IMortgageApplicationRepository repository) => _repository = repository;
    // ...
}
```

### Step 2 — Register in DI

In `src/MortgageFraud.Application/DependencyInjection.cs`, add:

```csharp
services.AddScoped<IFraudRule, YourNewRule>();
```

**That's all.** The `RealTimeFraudRulesEngine` picks it up automatically via `IEnumerable<IFraudRule>`.

### Step 3 — Update the score normalisation denominator

The normalised score is `sum(contributions) / total_rules`. Adding a new rule increases `total_rules`, which **lowers** the score for the same triggered set. Verify thresholds in `CombinedRiskScorer` still reflect business intent after adding a rule.

### Step 4 — Update the table in this README

Add an entry to the rules table in [Section 5.1](#51-real-time-rules-engine).

---

## 15. Extending the API with a New Version

To add a `v3` of a controller:

### Step 1 — Create the controller

```csharp
// src/MortgageFraud.API/Controllers/v3/MortgageApplicationController.cs
[ApiController]
[ApiVersion("3.0")]
[Route("api/v{version:apiVersion}/applications")]
[Authorize]
public sealed class MortgageApplicationController : ControllerBase { ... }
```

### Step 2 — No changes needed to `Program.cs`

`IApiVersionDescriptionProvider` automatically discovers all declared API versions for Swagger generation.

### Step 3 — If the new version needs new CQRS commands/queries

Add them to `MortgageFraud.Application/Commands/` or `Queries/`. MediatR auto-registers all handlers from the assembly.

---

## 16. Logging and Observability

### Structured Log Fields

All log entries include the following structured fields (via `LoggingSanitizerMiddleware` scope):

| Field | Source |
|-------|--------|
| `TraceId` | `HttpContext.TraceIdentifier` |
| `RequestPath` | `HttpContext.Request.Path` |

### Key Log Events

| Logger | Level | Event |
|--------|-------|-------|
| `SubmitMortgageApplicationCommandHandler` | Information | `Application {ApplicationId} processed. RiskBand={Band} FinalScore={Score} RequiresReview={Review}` |
| `RealTimeFraudRulesEngine` | Information | `Rules engine completed. TriggeredRules={n}/{total}` |
| `OutboxRelayService` | Warning | `Failed to publish outbox message {Id}` |
| `OutboxRelayService` | Error | `Failed to persist processed/failed state` |
| `RedisFraudScoreCache` | Debug | Cache HIT / MISS per SSN hash |
| `DatabricksTokenProvider` | Information | Token acquired / refreshed |
| `SsnHashingService` | (nothing logged) | — SSN-adjacent code must never log |

### PII Redacted Fields in Logs

The `LoggingSanitizerMiddleware` redacts these query string keys: `ssn`, `income`, `dob`, `dateofbirth`, `fullname`, `password`, `creditcardnumber`.

---

## 17. Health Checks

The `/health` endpoint is registered in `Program.cs` and checks:

| Check name | What it tests |
|-----------|--------------|
| `sqlserver` | EF Core `CanConnectAsync()` to SQL Server |
| `redis` | Redis `PING` command via StackExchange.Redis |

**Response when healthy:**

```json
{
  "status": "Healthy",
  "results": {
    "sqlserver": { "status": "Healthy" },
    "redis": { "status": "Healthy" }
  }
}
```

Response is HTTP `200` when healthy, `503` when degraded or unhealthy. Wire this into your Azure Load Balancer or Application Gateway health probe.

---

## 18. Known Constraints and Trade-offs

| Constraint | Detail | Resolution path |
|-----------|--------|----------------|
| **Outbox does not retry with backoff** | Failed messages are retried on every 5s poll indefinitely. A message that always fails (e.g. malformed payload) will generate log noise forever. | Add `RetryCount` and `NextRetryAt` columns to `OutboxMessage` with exponential backoff scheduling. |
| **ML score is eventually consistent** | A newly submitted application may score at 100% rules weight until Databricks completes its batch run. | Acceptable by design. `IsMlScorePending=true` signals this to consumers for deferred re-evaluation. |
| **Databricks polling is synchronous** | Analytics endpoints block the request thread while polling Databricks. | Acceptable for internal analytics (non-SLA bound). For production SLA, expose async job submission + webhook. |
| **SSN HMAC key not rotatable without migration** | Key rotation requires rehashing all SsnHash values in the DB. | Document and gate this as a major change requiring a coordinated migration script. |
| **Single-region** | No geo-replication or failover is configured. | Add Azure SQL active geo-replication and Redis geo-replication for multi-region resilience. |
| **No dead-letter queue for outbox** | Messages that fail consistently land in `OutboxMessages.Error` but are never moved to a dead-letter store. | Add a max retry count; mark messages as `Dead` after N failures; alert on dead-letter accumulation. |

---

## 19. NuGet Package Inventory

### MortgageFraud.Application

| Package | Version | Purpose |
|---------|---------|---------|
| `MediatR` | 12.4.1 | CQRS dispatcher |
| `FluentValidation` | 11.11.0 | Command validation |
| `FluentValidation.DependencyInjectionExtensions` | 11.11.0 | DI registration for validators |
| `Microsoft.Extensions.Logging.Abstractions` | 8.0.3 | `ILogger<T>` |
| `Microsoft.Extensions.DependencyInjection.Abstractions` | 8.0.2 | `IServiceCollection` |

### MortgageFraud.Infrastructure

| Package | Version | Purpose |
|---------|---------|---------|
| `Microsoft.EntityFrameworkCore.SqlServer` | 8.0.11 | SQL Server ORM |
| `Azure.Messaging.ServiceBus` | 7.18.4 | Service Bus publisher |
| `StackExchange.Redis` | 2.8.16 | Redis client |
| `Microsoft.Extensions.Caching.StackExchangeRedis` | 8.0.11 | Redis DI integration |
| `Azure.Identity` | 1.13.1 | Managed Identity / `DefaultAzureCredential` |
| `Azure.Security.KeyVault.Secrets` | 4.7.0 | Key Vault secret retrieval |
| `Microsoft.Extensions.Http.Resilience` | 8.10.0 | Polly v8 HTTP resilience |
| `Microsoft.Extensions.Http` | 8.0.1 | `IHttpClientFactory` |

### MortgageFraud.API

| Package | Version | Purpose |
|---------|---------|---------|
| `Asp.Versioning.Mvc` | 8.1.0 | URL segment API versioning |
| `Asp.Versioning.Mvc.ApiExplorer` | 8.1.0 | Versioned Swagger groups |
| `Swashbuckle.AspNetCore` | 6.9.0 | OpenAPI / Swagger UI |
| `Microsoft.AspNetCore.Authentication.JwtBearer` | 8.0.11 | JWT Bearer auth (AAD) |
| `Microsoft.Extensions.Diagnostics.HealthChecks.EntityFrameworkCore` | 8.0.11 | EF Core health check |
| `AspNetCore.HealthChecks.Redis` | 8.0.1 | Redis health check |

---

---

# PART 2 — Databricks Data Pipeline

---

## 21. Pipeline Architecture Overview

The Databricks layer processes raw mortgage application events from Azure Event Hub / Kafka into a Medallion Architecture (Bronze → Silver → Gold) that feeds both the real-time API (via Redis + Databricks SQL endpoint) and offline analytics dashboards.

```
Azure Event Hub                 Databricks
(Kafka-compatible)               Notebooks
      │
      ▼  Event Hub Capture
  ADLS Gen2 ──────────────► 01_bronze_ingestion.py
  (landing zone)                    │
                              bronze.mortgage_applications  (Delta + CDF)
                              bronze.mortgage_applications_quarantine
                                    │
                                    ▼ readChangeFeed
                              02_silver_transformation.py
                                    │
                              silver.mortgage_applications_clean   (MERGE)
                              silver.mortgage_applications_rejected
                                    │
                                    ▼
                              03_gold_aggregation.py
                                    │
                    ┌───────────────┼─────────────────┐
                    ▼               ▼                  ▼
          fraud_velocity    geo_anomaly_flags   income_risk_profiles
             _metrics
                                    │
                                    ▼
                              04_ml_batch_scoring.py
                                    │
                    ┌───────────────┼────────────────┐
                    ▼               ▼                 ▼
            fraud_score_history   SHAP values     Redis Cache
            (gold Delta table)    (MapType col)   fraud:mlscore:{hash}
                                    │
                                    ▼  (daily 02:00 UTC)
                              05_delta_maintenance.py
                                    │
                              admin.maintenance_log
```

---

## 22. Notebook Descriptions

| # | File | Layer | Trigger | Key Output |
|---|------|-------|---------|------------|
| 01 | `01_bronze_ingestion.py` | Bronze | Streaming / Event-driven | `bronze.mortgage_applications` |
| 02 | `02_silver_transformation.py` | Silver | CDF stream / Scheduled | `silver.mortgage_applications_clean` |
| 03 | `03_gold_aggregation.py` | Gold | Scheduled (15 min) | 5 Gold feature tables |
| 04 | `04_ml_batch_scoring.py` | Gold | Scheduled (15 min) | `gold.fraud_score_history` + Redis |
| 05 | `05_delta_maintenance.py` | Admin | Scheduled (daily 02:00) | `admin.maintenance_log` |

### 01 — Bronze Ingestion
- Reads via **Auto Loader** (`cloudFiles` format) from Event Hub Capture path on ADLS Gen2
- Explicit `StructType` schema definition prevents inferred-type drift
- Adds system columns: `_ingestion_timestamp`, `_source_topic`, `_kafka_offset`, `ingestion_date`
- `foreachBatch` routes invalid records to quarantine instead of poisoning the main table
- Delta table has CDF + auto-optimize + partition by `ingestion_date`
- Widget `trigger_mode` supports `availableNow` (scheduled) and `continuous` (real-time)

### 02 — Silver Transformation
- Reads `bronze.mortgage_applications` via **Change Data Feed** (only processes changes)
- Validates income range (10 k–10 M), loan amount (50 k–5 M), geo lat/lng bounds
- Normalises property address: `lower(trim(regexp_replace(addr, '\s+', ' ')))`
- Derives `property_address_hash = SHA-256(normalised address)` for dedup key
- **MERGE INTO** via `DeltaTable` — keeps latest `submission_timestamp` per `(ssn_hash, property_address_hash, submission_date)`
- Rejected records include `validation_errors: ARRAY<STRING>` and `rejection_reason`

### 03 — Gold Aggregation
- `fraud_velocity_metrics`: `Window.rangeBetween` counts at 10 min / 1 hr / 24 hr
- `geo_anomaly_flags`: Haversine UDF; anomaly when distance > 500 km within 2 h
- `income_risk_profiles`: `percentile_approx` at P25/P50/P75/P95 per risk band
- `fraud_score_history`: schema-only table (populated by Notebook 04)
- `dashboard_summary`: full-table refresh every run; joins silver + gold for KPI counts

### 04 — ML Batch Scoring
- Watermark in `gold._batch_watermarks` prevents re-scoring already-processed records
- `mlflow.pyfunc.spark_udf` runs the model in parallel on Spark executors
- SHAP: `@pandas_udf(MapType)` with `shap.TreeExplainer` — broadcast model URI
- Redis push: `foreachPartition` with redis-py pipeline batches of 500 (`SETEX`, TTL 900 s)
- MERGE result into `gold.fraud_score_history` (keyed on `application_id`)
- Notebook exits cleanly with `dbutils.notebook.exit` when no new records

### 05 — Delta Maintenance
- OPTIMIZE + ZORDER for large tables; plain file compaction for aggregation tables
- VACUUM retains 720 hours (30 days) of time-travel history
- Dry-run mode: logs the plan without executing any DML
- All results (duration, file count, status, error_message) written to `admin.maintenance_log`
- Raises `RuntimeError` on any FAILED operation → triggers Databricks run failure alert

---

## 23. Delta Lake Table Schemas

### Bronze

#### `bronze.mortgage_applications`
| Column | Type | Notes |
|--------|------|-------|
| `application_id` | STRING | Business PK |
| `ssn_hash` | STRING | HMAC-SHA256 hash of SSN |
| `applicant_name` | STRING | |
| `income` | DOUBLE | |
| `property_address` | STRING | |
| `loan_amount` | DOUBLE | |
| `submission_timestamp` | TIMESTAMP | |
| `geo_lat` | DOUBLE | |
| `geo_lng` | DOUBLE | |
| `raw_payload` | STRING | JSON string of original event |
| `_ingestion_timestamp` | TIMESTAMP | System column |
| `_source_topic` | STRING | Kafka/Event Hub topic name |
| `_kafka_offset` | LONG | -1 for file-based capture mode |
| `ingestion_date` | DATE | **Partition column** |

Table properties: `delta.enableChangeDataFeed = true`, auto-optimize, auto-compact

#### `bronze.mortgage_applications_quarantine`
Same columns as above plus:
| Column | Type | Notes |
|--------|------|-------|
| `quarantine_reason` | STRING | E.g. `NULL_APPLICATION_ID`, `INVALID_INCOME` |
| `_quarantine_timestamp` | TIMESTAMP | |
| `_batch_id` | STRING | Streaming batch ID |

---

### Silver

#### `silver.mortgage_applications_clean`
All bronze columns (excluding quarantine columns) plus:
| Column | Type | Notes |
|--------|------|-------|
| `property_address_hash` | STRING | SHA-256 of normalised address |
| `loan_to_income_ratio` | DOUBLE | `loan_amount / income` |
| `submission_date` | DATE | Derived from timestamp |
| `submission_year` | INT | **Partition column** |
| `submission_month` | INT | **Partition column** |
| `_last_updated` | TIMESTAMP | Set on every MERGE |

Dedup key: `(ssn_hash, property_address_hash, submission_date)`
CDF enabled, MERGE-based upsert only.

#### `silver.mortgage_applications_rejected`
Bronze columns plus:
| Column | Type | Notes |
|--------|------|-------|
| `validation_errors` | ARRAY\<STRING\> | All failing rule names |
| `rejection_reason` | STRING | `"; "` delimited string of errors |
| `_rejection_timestamp` | TIMESTAMP | |
| `_source_batch_id` | STRING | CDF batch ID |

---

### Gold

#### `gold.fraud_velocity_metrics`
| Column | Type | Notes |
|--------|------|-------|
| `application_id` | STRING | PK |
| `ssn_hash` | STRING | |
| `submission_timestamp` | TIMESTAMP | |
| `app_count_10min` | LONG | Rolling 10-min count |
| `app_count_1hr` | LONG | Rolling 1-hr count |
| `app_count_24hr` | LONG | Rolling 24-hr count |
| `velocity_flag` | BOOLEAN | `app_count_10min > 3` |
| `computed_at` | TIMESTAMP | |

#### `gold.geo_anomaly_flags`
| Column | Type | Notes |
|--------|------|-------|
| `application_id` | STRING | PK |
| `ssn_hash` | STRING | |
| `submission_timestamp` | TIMESTAMP | |
| `geo_lat / geo_lng` | DOUBLE | Current location |
| `prev_lat / prev_lng` | DOUBLE | Previous application |
| `distance_km` | DOUBLE | Haversine distance |
| `geo_anomaly` | BOOLEAN | `distance_km > 500` within 2 h |
| `hours_since_prev` | DOUBLE | |
| `computed_at` | TIMESTAMP | |

#### `gold.income_risk_profiles`
| Column | Type |
|--------|------|
| `risk_band` | STRING (PK) |
| `application_count` | LONG |
| `anomaly_count` | LONG |
| `avg_loan_to_income` | DOUBLE |
| `p25/p50/p75/p95_loan_to_income` | DOUBLE |
| `computed_at` | TIMESTAMP |

#### `gold.fraud_score_history`
| Column | Type | Notes |
|--------|------|-------|
| `application_id` | STRING | PK |
| `ssn_hash` | STRING | |
| `rules_score` | DOUBLE | Written by API (Outbox relay) |
| `ml_score` | DOUBLE | Written by Notebook 04 |
| `final_score` | DOUBLE | `rules×0.40 + ml×0.60` |
| `risk_band` | STRING | **Partition column** |
| `decision_timestamp` | TIMESTAMP | |
| `model_version` | STRING | E.g. `MortgageFraudDetector/v7` |
| `triggered_rules` | ARRAY\<STRING\> | Rule names that fired |
| `shap_values` | MAP\<STRING, DOUBLE\> | Per-feature SHAP contributions |
| `decision_date` | DATE | **Partition column** |

ZORDER BY `ssn_hash`. CDF enabled.

#### `gold.dashboard_summary`
| Column | Type |
|--------|------|
| `summary_timestamp` | TIMESTAMP |
| `apps_today/this_week/this_month` | LONG |
| `high/medium/low_risk_count` | LONG |
| `pending_review_count` | LONG |
| `avg_ml_score / avg_rules_score` | DOUBLE |

#### `gold._batch_watermarks`
| Column | Type |
|--------|------|
| `job_name` | STRING (PK) |
| `last_processed_timestamp` | TIMESTAMP |
| `last_run_at` | TIMESTAMP |
| `records_scored` | LONG |

#### `admin.maintenance_log`
| Column | Type | Notes |
|--------|------|-------|
| `run_id` | STRING | UUID per maintenance run |
| `run_timestamp` | TIMESTAMP | |
| `table_name` | STRING | |
| `operation` | STRING | `OPTIMIZE` / `VACUUM` / `SKIPPED` |
| `zorder_columns` | STRING | NULL for plain compaction |
| `rows_before` | LONG | |
| `rows_after` | LONG | |
| `files_removed` | LONG | |
| `duration_seconds` | DOUBLE | |
| `dry_run` | BOOLEAN | |
| `status` | STRING | `SUCCESS` / `FAILED` / `DRY_RUN` |
| `error_message` | STRING | Truncated to 2 000 chars |

---

## 24. Scheduling Recommendations

| Notebook | Trigger Type | Recommended Schedule | Databricks Job Setting |
|----------|-------------|---------------------|----------------------|
| 01 Bronze | Streaming, continuous | Always-on cluster trigger | `trigger(continuous="1 second")` |
| 01 Bronze | Micro-batch, scheduled | Every 5 minutes | `trigger(availableNow=True)` + Databricks Schedule |
| 02 Silver | Downstream of 01 | Every 5 minutes (job dependency) | `trigger(availableNow=True)` |
| 03 Gold | Scheduled | Every 15 minutes | Databricks Workflow task |
| 04 ML Scoring | Downstream of 03 | Every 15 minutes | Databricks Workflow task |
| 05 Maintenance | Scheduled | Daily 02:00 UTC | Databricks Workflow, off-peak |

**Recommended Databricks Workflow DAG:**
```
01_bronze (streaming, continuous cluster)
    └─► 02_silver (scheduled, 5 min)
            └─► 03_gold (scheduled, 15 min)
                    └─► 04_ml_scoring (scheduled, 15 min)

05_maintenance (independent, daily 02:00 UTC)
```

---

## 25. Databricks Secret Scope Setup

All sensitive credentials are stored in a Databricks-backed secret scope named `mortgage-fraud`.
**Do not hard-code secrets** — the notebooks read them via `dbutils.secrets.get(...)`.

### Step 1 — Create the Secret Scope (Databricks CLI)
```bash
databricks secrets create-scope \
  --scope mortgage-fraud \
  --scope-backend-type DATABRICKS
```

### Step 2 — Store Required Secrets
```bash
# Redis credentials
databricks secrets put --scope mortgage-fraud --key redis-host
databricks secrets put --scope mortgage-fraud --key redis-port    # e.g. 6380
databricks secrets put --scope mortgage-fraud --key redis-password

# Kafka / Event Hub connection (for direct Kafka mode in Notebook 01)
databricks secrets put --scope mortgage-fraud --key kafka-sasl-jaas-config
databricks secrets put --scope mortgage-fraud --key kafka-bootstrap-servers
```

### Step 3 — Grant Cluster ACLs
```bash
databricks secrets put-acl \
  --scope mortgage-fraud \
  --principal <service-principal-or-group> \
  --permission READ
```

### Usage in Notebooks
```python
redis_host     = dbutils.secrets.get(scope="mortgage-fraud", key="redis-host")
redis_password = dbutils.secrets.get(scope="mortgage-fraud", key="redis-password")
```

---

## 26. MLflow Model Registry Usage

### Register a Model After Training
```python
import mlflow

with mlflow.start_run():
    # ... train model ...
    mlflow.sklearn.log_model(
        model,
        artifact_path="model",
        registered_model_name="MortgageFraudDetector"
    )
```

### Promote to Production
```python
from mlflow.tracking import MlflowClient

client = MlflowClient()
client.transition_model_version_stage(
    name="MortgageFraudDetector",
    version="<version_number>",
    stage="Production",
    archive_existing_versions=True   # Demotes previous Production version
)
```

### Model Feature Contract
The model must accept a `struct` with these exact fields (in this order):

| Feature | Type | Preprocessing |
|---------|------|---------------|
| `income` | double | raw |
| `loan_amount` | double | raw |
| `loan_to_income_ratio` | double | `loan_amount / income`, fill 0.0 |
| `geo_lat` | double | fill 0.0 |
| `geo_lng` | double | fill 0.0 |
| `app_count_10min` | int | from velocity table, fill 0 |
| `app_count_1hr` | int | from velocity table, fill 0 |
| `velocity_flag_int` | int | `bool → int`, fill 0 |
| `distance_km` | double | from geo table, fill 0.0 |
| `geo_anomaly_int` | int | `bool → int`, fill 0 |
| `is_weekend_submission` | int | `dayofweek in [1,7]`, fill 0 |
| `hour_of_day` | int | `hour(submission_timestamp)` |

---

## 27. ADLS Gen2 Mount Points

Notebooks expect the following ADLS Gen2 paths to be mounted on `/mnt/`:

```python
# Run once per Databricks cluster / workspace
configs = {
    "fs.azure.account.auth.type":                 "OAuth",
    "fs.azure.account.oauth.provider.type":       "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
    "fs.azure.account.oauth2.client.id":          dbutils.secrets.get("mortgage-fraud", "sp-client-id"),
    "fs.azure.account.oauth2.client.secret":      dbutils.secrets.get("mortgage-fraud", "sp-client-secret"),
    "fs.azure.account.oauth2.client.endpoint":    f"https://login.microsoftonline.com/{tenant_id}/oauth2/token",
}

dbutils.fs.mount(
    source      = "abfss://datalake@<storage>.dfs.core.windows.net/",
    mount_point = "/mnt/datalake",
    extra_configs = configs
)
```

Mount layout expected by the notebooks:

```
/mnt/datalake/
├── landing/mortgage-applications/     ← Event Hub Capture JSON files (Notebook 01 input)
├── checkpoints/
│   ├── bronze/mortgage_applications/
│   └── silver/mortgage_applications_clean/
├── schema/bronze/mortgage_applications/ ← Auto Loader schema evolution cache
├── bronze/                             ← Delta table storage
├── silver/
├── gold/
└── admin/
```

---

# PART 3 — Delta Table DDL (SQL)

---

## 28. DDL File Structure

The authoritative CREATE TABLE statements for every managed Delta table are in:

```
sql/
└── delta_ddl.sql     ← single file, 11 tables, all layers
```

The file is structured in execution order:

| Section | Content |
|---------|---------|
| `CREATE DATABASE` | 4 databases (bronze, silver, gold, admin) with LOCATION |
| Bronze (Tables 1–2) | `bronze.mortgage_applications`, `bronze.mortgage_applications_quarantine` |
| Silver (Tables 3–4) | `silver.mortgage_applications_clean`, `silver.mortgage_applications_rejected` |
| Gold (Tables 5–10) | Velocity, geo anomaly, income profiles, score history, dashboard summary, watermarks |
| Admin (Table 11) | `admin.maintenance_log` |
| Post-DDL hints | Commented OPTIMIZE + ZORDER statements for initial load |

Every column carries a `COMMENT` explaining:
- Its business meaning
- Whether/why it may be NULL
- How it is computed or derived
- Which rule or component consumes it

Every table carries a table-level `COMMENT` describing the population strategy (MERGE / Append / TRUNCATE+INSERT) and the consuming systems.

---

## 29. How to Apply the DDL

### Option A — Databricks SQL Editor (recommended)

1. Open your Databricks workspace → **SQL Editor**
2. Select your SQL Warehouse in the top-right dropdown
3. Copy the contents of `sql/delta_ddl.sql` and paste into the editor
4. Click **Run All** (or Ctrl+Shift+Enter)
5. All `CREATE DATABASE IF NOT EXISTS` and `CREATE TABLE IF NOT EXISTS` statements run idempotently

### Option B — Databricks CLI (`databricks` v0.200+)

```bash
# Upload to DBFS
databricks fs cp sql/delta_ddl.sql dbfs:/tmp/mortgage/delta_ddl.sql

# Execute via REST API (replace with your warehouse ID)
databricks sql execute \
  --warehouse-id <sql-warehouse-id> \
  --statement "$(cat sql/delta_ddl.sql)"
```

### Option C — From a Databricks Notebook

```python
# In a Python cell — reads the file from the repo or DBFS and executes each statement
ddl_path = "/Workspace/Repos/<user>/netCOREApi/sql/delta_ddl.sql"
with open(ddl_path) as f:
    ddl_text = f.read()

# Split on statement separator (each statement ends with ;)
statements = [s.strip() for s in ddl_text.split(";") if s.strip() and not s.strip().startswith("--")]
for stmt in statements:
    spark.sql(stmt)
    print(f"✓ Executed: {stmt[:80]}...")
```

### Option D — Terraform / Databricks Terraform Provider

```hcl
resource "databricks_sql_query" "delta_ddl" {
  name  = "mortgage-fraud-delta-ddl"
  query = file("${path.module}/sql/delta_ddl.sql")
}
```

### Dry-Run Verification

Run the following after applying the DDL to confirm all tables exist:

```sql
SHOW TABLES IN bronze;
SHOW TABLES IN silver;
SHOW TABLES IN gold;
SHOW TABLES IN admin;

-- Verify TBLPROPERTIES on a CDF-enabled table
DESCRIBE EXTENDED bronze.mortgage_applications;
```

---

## 30. Table Lineage and Dependency Diagram

```
Event Hub / ADLS Capture
(JSON events)
        │
        ▼  Auto Loader (cloudFiles)          [Notebook 01]
┌──────────────────────────────┐
│ bronze.mortgage_applications  │  PARTITIONED BY (ingestion_date)
│   CDF ✓  ZORDER(ssn_hash)   │  TBLPROPERTIES: CDF, auto-optimize
└──────────────┬───────────────┘
               │ readChangeFeed = true
               ├──────────────────────────────────────────┐
               │ failed rows                              │ valid rows
               ▼                                          ▼  MERGE INTO    [Notebook 02]
┌──────────────────────────────┐  ┌──────────────────────────────────────────┐
│ bronze.                      │  │ silver.mortgage_applications_clean        │
│  mortgage_applications_      │  │   PARTITIONED BY (submission_year, month) │
│  quarantine                  │  │   CDF ✓  ZORDER(ssn_hash, sub_timestamp) │
└──────────────────────────────┘  └────────────────────────┬─────────────────┘
                                                           │                │
                                  rejected rows            │                │
                                  ┌────────────────────────┘                │
                                  ▼                                         │
                   ┌──────────────────────────────┐                        │
                   │ silver.                       │         [Notebook 03] ▼
                   │  mortgage_applications_       │  ┌──────────────────────────────────┐
                   │  rejected                     │  │ gold.fraud_velocity_metrics       │
                   └──────────────────────────────┘  │   MERGE  CDF ✓                   │
                                                      ├──────────────────────────────────┤
                                                      │ gold.geo_anomaly_flags            │
                                                      │   MERGE  CDF ✓                   │
                                                      ├──────────────────────────────────┤
                                                      │ gold.income_risk_profiles         │
                                                      │   MERGE                           │
                                                      ├──────────────────────────────────┤
                                                      │ gold.dashboard_summary            │
                                                      │   TRUNCATE + INSERT               │
                                                      └─────────────────┬────────────────┘
                                                                        │
                                                        [Notebook 04]  ▼
                                                      ┌──────────────────────────────────┐
                                                      │ gold.fraud_score_history          │
                                                      │   PARTITIONED BY (risk_band,      │
                                                      │                   decision_date)  │
                                                      │   MERGE  CDF ✓                   │
                                                      │   ZORDER BY (ssn_hash)           │
                                                      └──────────────┬───────────────────┘
                                                                     │
                                                            Redis Cache push
                                                      fraud:mlscore:{ssn_hash}  TTL 900s
                                                                     │
                                                      ┌──────────────▼───────────────────┐
                                                      │ gold._batch_watermarks            │
                                                      │   MERGE (one row per job_name)    │
                                                      └──────────────────────────────────┘

[Notebook 05 — daily 02:00 UTC]
    OPTIMIZE + ZORDER all tables      →  admin.maintenance_log (APPEND)
    VACUUM RETAIN 720 HOURS all tables
```

**Key:**
- `CDF ✓` — `delta.enableChangeDataFeed = true` (downstream read via `readChangeFeed`)
- `MERGE` — MERGE INTO (upsert), keyed on `application_id` or natural key per table
- `ZORDER` — applied by Notebook 05 during daily OPTIMIZE

---

## 31. Column Naming Conventions

| Convention | Meaning | Examples |
|------------|---------|---------|
| No prefix | Business column from application domain | `application_id`, `ssn_hash`, `income` |
| `_` prefix | System / infrastructure metadata | `_ingestion_timestamp`, `_last_updated`, `_kafka_offset` |
| `_hash` suffix | SHA-256 or HMAC-SHA256 derived hash | `ssn_hash`, `property_address_hash` |
| `_flag` suffix | Boolean fraud signal directly consumed by a rule | `velocity_flag`, `geo_anomaly` |
| `_count_*` suffix | Rolling window aggregation count | `app_count_10min`, `app_count_1hr` |
| `p{N}_*` prefix | Percentile approximation column | `p25_loan_to_income`, `p95_loan_to_income` |
| `prev_*` prefix | Lag-window previous value | `prev_lat`, `prev_lng` |
| `shap_*` prefix | SHAP explainability output | `shap_values` |
| `avg_*` prefix | Arithmetic mean aggregation | `avg_loan_to_income`, `avg_ml_score` |

---

## 32. TBLPROPERTIES Reference

The following properties are used consistently across all managed Delta tables:

| Property | Value | Purpose | Tables Applied |
|----------|-------|---------|----------------|
| `delta.enableChangeDataFeed` | `true` | Enables CDF — lets downstream notebooks read only changed rows via `readChangeFeed=true` | bronze, silver_clean, gold velocity/geo/score_history |
| `delta.autoOptimize.optimizeWrite` | `true` | Databricks-specific: coalesces small files during write operations | All tables |
| `delta.autoOptimize.autoCompact` | `true` | Databricks-specific: triggers background compaction after writes | All non-watermark tables |
| `delta.minReaderVersion` | `2` | Minimum Delta protocol reader version required by CDF | CDF-enabled tables |
| `delta.minWriterVersion` | `4` | Minimum Delta protocol writer version required to produce CDF entries | CDF-enabled tables |

**Schema enforcement** (rejecting writes with extra columns not in the table schema) is **active by default** for all Delta tables. It does not require a TBLPROPERTIES entry.

**Schema evolution** (e.g. `schemaEvolutionMode = addNewColumns`) is configured at the **reader / writer level** in notebook widgets — not in TBLPROPERTIES.

---

# PART 4 — Fraud Detection SQL Queries

---

## 33. Query Catalog

All queries live in `sql/fraud_queries.sql` and run against the Gold / Silver Delta tables.
Every query begins with a `DECLARE OR REPLACE VARIABLE` block — change the defaults there to tune the lookback window, thresholds, and target IDs before running.

| ID | Query | Primary Table(s) | Key Technique | Typical Use |
|----|-------|-----------------|---------------|-------------|
| Q1 | Duplicate SSN detection | `silver.mortgage_applications_clean` | `GROUP BY HAVING COUNT(DISTINCT …) > 1` + `COLLECT_SET` | Daily fraud triage |
| Q2 | Velocity anomalies | `silver` + `gold.fraud_velocity_metrics` | `RANGE BETWEEN INTERVAL 10 MINUTES PRECEDING` window | Real-time alert feed |
| Q3 | Geo anomaly — impossible travel | `gold.geo_anomaly_flags` + `silver` + `gold.fraud_score_history` | Inline Haversine SQL + gold pre-computed flag | Ops investigation |
| Q4 | High-risk income profiles | `silver` + `gold.fraud_score_history` | `PERCENTILE_APPROX`, `LAG` WoW delta, surge flag | Weekly risk report |
| Q5 | Fraud pattern heatmap | `silver` + `gold.fraud_score_history` | `HOUR()`, `DAYOFWEEK()`, relative volume index | Dashboard widget |
| Q6A | Time travel snapshot | `silver TIMESTAMP AS OF` + `gold.fraud_score_history TIMESTAMP AS OF` | Delta time travel | Compliance / incident response |
| Q6B | Full CDF change history | `table_changes('silver…')` + `table_changes('gold.fraud_score_history…')` | Change Data Feed | Audit trail |
| Q6C | Delta version history | `DESCRIBE HISTORY silver.mortgage_applications_clean` | Delta `DESCRIBE HISTORY` | Operational debugging |
| Q7a | Top rule frequency | `gold.fraud_score_history` + `LATERAL VIEW EXPLODE` | Array explode, `RANK()` window | Model calibration |
| Q7b | Rule co-occurrence matrix | `gold.fraud_score_history` | Double `LATERAL VIEW EXPLODE` self-join | Feature engineering insight |

---

## 34. Query Documentation

### Q1 — Duplicate SSN Detection

**Business question:** Which applicants submitted to more than one distinct property address in the last 30 days?

**Signal meaning:** An applicant pursuing multiple properties simultaneously may indicate:
- Identity fraud (the SSN hash belongs to a stolen identity being used in parallel applications)
- Straw-buyer activity (applying at multiple addresses on behalf of a third party)

**Key SQL decisions:**
- `COUNT(DISTINCT property_address_hash)` — uses the normalised, SHA-256 hashed address to avoid case/whitespace false duplicates
- `COLLECT_SET(property_address)` — returns a deduplicated array of actual addresses for ops review without a JOIN explosion
- `ROW_NUMBER()` sub-query — attaches the most recent application's financial profile for triage without inflating the output row count
- Partition pruning via `submission_date >= CURRENT_DATE() - MAKE_INTERVAL(0, 0, v_lookback_days)`

**Configurable parameters:**

| Variable | Default | Description |
|----------|---------|-------------|
| `v_lookback_days` | `30` | Rolling window in days to search for duplicate SSNs |

---

### Q2 — Velocity Anomalies

**Business question:** Which applications belong to a burst of more than 3 submissions by the same applicant in any rolling 10-minute window?

**Signal meaning:** Submitting 4+ applications within 10 minutes is almost impossible for legitimate borrowers and strongly indicates automated fraud tooling or bot-driven application flooding.

**Key SQL decisions:**
- `RANGE BETWEEN INTERVAL 10 MINUTES PRECEDING AND CURRENT ROW` — native Databricks SQL interval-based window avoiding the epoch-cast workaround required in Spark 3.1; correctly handles DST boundary edge cases
- Three window sizes (10 min, 1 hr, 24 hr) on the same pass — avoids re-scanning silver three times
- `MIN(submission_timestamp) OVER (…)` captures the burst window start for downstream deduplication and alert generation
- Left join to `gold.fraud_velocity_metrics` for correlation with the pre-computed gold flag — differences indicate the gold table is stale and notebook 03 is behind schedule

**Configurable parameters:**

| Variable | Default | Description |
|----------|---------|-------------|
| `v_velocity_lookback_days` | `7` | Days of history to scan |
| `v_velocity_threshold` | `3` | Minimum app count (exclusive) to flag |

---

### Q3 — Geo Anomaly Detection (Impossible Travel)

**Business question:** Which applicants submitted applications from locations more than 500 km apart within a 2-hour window?

**Signal meaning:** Physically impossible (or highly improbable) travel distance in the elapsed time between two submissions. 500 km / 2 h = 250 km/h — faster than ground transport in almost all scenarios.

**Key SQL decisions:**
- Reads `gold.geo_anomaly_flags` (pre-computed) for efficiency instead of recomputing on silver directly
- Includes an **inline Haversine SQL recomputation** (`haversine_recomputed_km`) in the projection for spot-checking gold freshness and compliance evidence — both values are returned
- `INNER JOIN silver` — enriches with applicant financial context without a full silver scan (only anomaly rows join)
- `LEFT JOIN gold.fraud_score_history` — adds current risk band for triage prioritisation

**Haversine formula used:**
$$d = 2R \arcsin\!\left(\sqrt{\sin^2\!\frac{\Delta\phi}{2} + \cos\phi_1\cos\phi_2\sin^2\!\frac{\Delta\lambda}{2}}\right), \quad R = 6371\text{ km}$$

**Configurable parameters:**

| Variable | Default | Description |
|----------|---------|-------------|
| `v_geo_lookback_days` | `30` | Days of history to scan |
| `v_distance_threshold` | `500.0` | Minimum distance in km to flag |
| `v_time_window_hours` | `2.0` | Maximum elapsed hours between submissions |

---

### Q4 — High-Risk Income Profiles (Weekly)

**Business question:** How many applications with `loan_to_income_ratio > 10` arrived each week, and are there surge weeks?

**Signal meaning:** LTI > 10 means the requested loan is more than 10× the declared annual income — far outside any legitimate lending criterion. Weekly grouping surfaces coordinated fraud campaigns that spike in specific weeks.

**Key SQL decisions:**
- `DATE_TRUNC('week', submission_date)` — groups into ISO Monday-anchored weeks for consistent aggregation across month boundaries
- `LAG(COUNT(*)) OVER (ORDER BY submission_week_start)` — week-over-week delta computed as a single window pass avoiding a self-join
- `surge_week_flag = TRUE` when WoW count growth > 20% — configurable threshold for automated alerting
- `PERCENTILE_APPROX` at P95 captures extreme tail behaviour not visible in average LTI

**Configurable parameters:**

| Variable | Default | Description |
|----------|---------|-------------|
| `v_lti_threshold` | `10.0` | Minimum loan-to-income ratio to include |
| `v_lti_lookback_weeks` | `12` | Number of rolling weeks to include |

---

### Q5 — Fraud Pattern Heatmap

**Business question:** At which hour-of-day and day-of-week combination does fraud activity peak?

**Signal meaning:** Fraud bots typically operate during off-hours (late night / early morning weekdays) to avoid human review. The heatmap surfaces anomalous submission patterns invisible in aggregate counts.

**Output shape:** 168 rows (24 hours × 7 days) with application volume and ML score averages per cell. Feed directly into a Databricks dashboard chart with `hour_of_day` on X-axis and `day_of_week_num` on Y-axis, coloured by `avg_ml_score` or `high_risk_rate`.

**Key SQL decisions:**
- `relative_volume_index = COUNT(*) / AVG(COUNT(*)) OVER ()` — single-pass normalisation: values > 1.0 flag above-average activity cells without requiring a separate aggregate query
- `NULLIF(…, 0)` in the `high_risk_rate` division prevents division-by-zero for cells with zero scored applications
- `is_weekend` flag allows downstream bar-chart segmentation with a single boolean filter

**Configurable parameters:**

| Variable | Default | Description |
|----------|---------|-------------|
| `v_heatmap_lookback_days` | `90` | Days of history to build the heatmap over |

---

### Q6 — Time Travel Audit Queries

**Three sub-queries for different audit scenarios:**

#### Q6A — Point-in-time silver snapshot (`TIMESTAMP AS OF`)

Answers: *What did this application record look like at exactly 14:32 UTC on the incident date?*

Both silver and the fraud score history are queried `AS OF` the same timestamp, giving a consistent bi-temporal view of what the fraud engine evaluated.

```sql
FROM silver.mortgage_applications_clean TIMESTAMP AS OF v_as_of_timestamp AS ma
LEFT JOIN gold.fraud_score_history TIMESTAMP AS OF v_as_of_timestamp AS fsh
```

Also supports `VERSION AS OF <integer>` syntax for querying a specific Delta commit version.

#### Q6B — Full CDF change history (`table_changes`)

Answers: *What is every write that has ever touched this application_id across the entire silver and gold pipeline?*

`table_changes('table_name', start_timestamp)` returns all CDF rows including `_change_type` (`insert`, `update_preimage`, `update_postimage`, `delete`). Two tables are `UNION ALL`-ed into a single timeline ordered by `_commit_timestamp`.

#### Q6C — Delta version history (`DESCRIBE HISTORY`)

Answers: *When did each notebook run write to silver, and what was the commit metadata?*

Returns operation type, user/service principal, notebook path, cluster ID, and timestamp for the last 20 versions. Essential for root-cause investigation after a data quality incident.

**Configurable parameters:**

| Variable | Default | Description |
|----------|---------|-------------|
| `v_target_application_id` | `APP-000…001` | Application to inspect |
| `v_as_of_timestamp` | `CURRENT_TIMESTAMP() - 1 HOUR` | Point in time for Q6A |
| `v_cdf_start_timestamp` | `CURRENT_TIMESTAMP() - 7 DAYS` | CDF read start for Q6B |

---

### Q7 — Top Fraud Indicators

**Two sub-queries:**

#### Q7a — Single-rule frequency ranking

Answers: *Which fraud rules fire most often in HIGH-risk decisions in the last 7 days?*

`LATERAL VIEW EXPLODE(triggered_rules)` unnests the `ARRAY<STRING>` column into one row per rule per application. `RANK()` window function produces a leaderboard. The `pct_of_high_decisions` column uses `COUNT(DISTINCT …) OVER ()` (no `PARTITION BY`) for a single-pass percentage.

#### Q7b — Rule co-occurrence matrix

Answers: *Which pairs of rules tend to fire together?*

A double `LATERAL VIEW EXPLODE` self-join on `triggered_rules` produces all ordered pairs per application. `WHERE r1.rule_name < r2.rule_name` eliminates reverse duplicates and self-pairs algebraically rather than `DISTINCT` on the pair — more efficient at scale.

**Typical output used for:** identifying which rule combinations most reliably distinguish true fraud from false positives; informing which feature pairs to engineer for the next model version.

**Configurable parameters:**

| Variable | Default | Description |
|----------|---------|-------------|
| `v_top_rules_lookback_days` | `7` | Days of HIGH decisions to analyse |
| `v_top_n_rules` | `10` | Number of rules to return in Q7a |

---

## 35. Query Execution Guide

### Running in the Databricks SQL Editor

1. Open **SQL Editor** in your workspace
2. Select a **SQL Warehouse** (Serverless recommended for ad-hoc queries)
3. Open `sql/fraud_queries.sql`
4. Each query section is self-contained — select the `DECLARE` block plus the query body and run as a unit
5. To use **Query Parameters** UI instead of `DECLARE`: replace `v_lookback_days` with `{{lookback_days}}` and Databricks will render an input widget

### Running via Databricks Notebook (Python cell)

```python
# Set variable values
spark.sql("DECLARE OR REPLACE VARIABLE v_lookback_days INT DEFAULT 30")

# Run a specific query
result = spark.sql("""
    SELECT ssn_hash, COUNT(DISTINCT property_address_hash) AS distinct_addresses
    FROM silver.mortgage_applications_clean
    WHERE submission_date >= CURRENT_DATE() - MAKE_INTERVAL(0, 0, v_lookback_days)
    GROUP BY ssn_hash
    HAVING COUNT(DISTINCT property_address_hash) > 1
    ORDER BY distinct_addresses DESC
""")
result.display()
```

### Time Travel Parameter Formats

```sql
-- By timestamp string
FROM silver.mortgage_applications_clean TIMESTAMP AS OF '2026-04-01 14:00:00'

-- By timestamp expression
FROM silver.mortgage_applications_clean TIMESTAMP AS OF CURRENT_TIMESTAMP() - INTERVAL 6 HOURS

-- By Delta version number
FROM silver.mortgage_applications_clean VERSION AS OF 42

-- CDF by timestamp
SELECT * FROM table_changes('silver.mortgage_applications_clean', '2026-04-01T00:00:00')

-- CDF by version range
SELECT * FROM table_changes('silver.mortgage_applications_clean', 5, 10)
```

### Performance Tips

| Query | Optimisation Tip |
|-------|-----------------|
| Q1 (Duplicate SSN) | Add `AND submission_year = YEAR(CURRENT_DATE())` to restrict partition scan to current year |
| Q2 (Velocity) | For real-time dashboards, query `gold.fraud_velocity_metrics` directly (pre-computed) instead of recomputing on silver |
| Q3 (Geo anomaly) | Filter `gold.geo_anomaly_flags WHERE geo_anomaly = TRUE` before joining silver — avoids a full silver scan |
| Q4 (Income profiles) | Narrow `v_lti_lookback_weeks` to 4 for weekly reports; use 52 only for annual compliance reports |
| Q5 (Heatmap) | Cache result in a Delta table and refresh every 15 min; avoid running on a shared warehouse during peak hours |
| Q6B (CDF) | Set `v_cdf_start_timestamp` as close to the incident time as possible — CDF reads are O(versions in range) |
| Q7b (Co-occurrence) | Filter to `SIZE(triggered_rules) >= 2` before the double explode — avoids the self-join on single-rule applications |

---

## 20. Changelog

### v1.3.0 — April 12, 2026

**Fraud Detection SQL Queries — Part 4 release.** Full implementation of:

- ✅ `sql/fraud_queries.sql` — 7 production queries (Q1–Q7) in Databricks SQL dialect
- ✅ Q1: Duplicate SSN — `COUNT(DISTINCT property_address_hash)` with `COLLECT_SET` for ops triage
- ✅ Q2: Velocity anomalies — `RANGE BETWEEN INTERVAL 10 MINUTES PRECEDING` native interval window
- ✅ Q3: Geo anomaly — inline Haversine SQL + gold table cross-reference
- ✅ Q4: High-risk income profiles — weekly WoW delta, surge flag, `PERCENTILE_APPROX` tail analysis
- ✅ Q5: Fraud pattern heatmap — 168-cell `hour × day` grid with relative volume index
- ✅ Q6: Time travel audit — `TIMESTAMP AS OF`, `table_changes()` CDF history, `DESCRIBE HISTORY`
- ✅ Q7: Top fraud indicators — `LATERAL VIEW EXPLODE` frequency ranking + double-explode co-occurrence matrix
- ✅ README Sections 33–35: query catalog, per-query documentation with parameter tables, execution guide with performance tips

---

### v1.2.0 — April 12, 2026

**Delta Table DDL — Part 3 release.** Full implementation of:

- ✅ `sql/delta_ddl.sql` — 11 CREATE TABLE statements (4 databases, all 11 managed Delta tables)
- ✅ All columns documented with `COMMENT` (business meaning, nullability, derivation, consuming systems)
- ✅ PARTITIONED BY, TBLPROPERTIES (CDF, auto-optimize, protocol versions), table-level COMMENT on every table
- ✅ Post-DDL ZORDER hints for all high-cardinality tables
- ✅ README Sections 28–32: DDL structure, 4 application methods, full lineage ASCII diagram, column naming conventions, TBLPROPERTIES reference

---

### v1.1.0 — April 13, 2026

**Databricks Medallion Pipeline — Part 2 release.** Full implementation of:

- ✅ `notebooks/01_bronze_ingestion.py` — Auto Loader streaming, CDF-enabled Delta, quarantine routing
- ✅ `notebooks/02_silver_transformation.py` — CDF-based MERGE upsert, validation, dedup via window function
- ✅ `notebooks/03_gold_aggregation.py` — Velocity metrics, Haversine geo anomaly, income profiles, dashboard summary
- ✅ `notebooks/04_ml_batch_scoring.py` — MLflow `spark_udf`, SHAP `pandas_udf`, Redis push via pipeline batches
- ✅ `notebooks/05_delta_maintenance.py` — OPTIMIZE + ZORDER + VACUUM + `admin.maintenance_log`
- ✅ README Sections 21–27: pipeline architecture, table schemas, scheduling, secret scope, MLflow registry, ADLS mounts

---

### v1.0.0 — April 12, 2026

**Initial production release.** Full implementation of:

- ✅ Clean Architecture solution (5 projects)
- ✅ Domain layer: `MortgageApplication` aggregate root, domain events, value objects
- ✅ CQRS with MediatR — `SubmitMortgageApplicationCommand` full 5-step handler
- ✅ FluentValidation via MediatR `ValidationBehaviour` pipeline
- ✅ 4 real-time fraud rules: Velocity, DuplicateSSN, GeoAnomaly, IncomeAnomaly
- ✅ `CombinedRiskScorer` — 40/60 rules/ML weighting, graceful ML-absent fallback
- ✅ Redis cache integration for ML scores (`fraud:mlscore:{ssnHash}`, TTL 15min)
- ✅ Transactional Outbox Pattern with `OutboxRelayService` (`BackgroundService`, 5s poll)
- ✅ Azure Service Bus publisher (Managed Identity)
- ✅ Databricks SQL REST API client with AAD token rotation + async polling
- ✅ Polly v8 resilience: retry (503/429 only, exponential backoff) + circuit breaker
- ✅ `SsnHashingService` — HMAC-SHA256, Key Vault key, memory zeroing on dispose
- ✅ `DatabricksTokenProvider` — AAD token cache with 5-minute proactive refresh
- ✅ EF Core SQL Server — owned GeoLocation, partial index on OutboxMessages
- ✅ API versioning v1 (rules) and v2 (rules + ML + analytics)
- ✅ `FraudAnalyticsController` — `high-risk-patterns` and `velocity-report` from Gold Delta
- ✅ `ExceptionHandlingMiddleware` — RFC-7807 problem details, stack traces in Dev only
- ✅ `LoggingSanitizerMiddleware` — redacts PII fields from query strings and log scopes
- ✅ JWT Bearer authentication (Azure AD / Entra ID)
- ✅ `FraudAnalyst` authorization policy
- ✅ Health checks for SQL Server and Redis
- ✅ Swagger UI with Bearer token security definition
- ✅ Auto-migration on startup (`db.Database.MigrateAsync()`)
- ✅ Build result: **0 errors, 0 warnings**


---

## 36. Typed Databricks SQL Client API

### Overview

`IDatabricksSqlClient` (in `MortgageFraud.Application.Abstractions`) exposes three methods that cover every query pattern in this system:

```csharp
// Method 1 — raw result (framework-internal use)
Task<IReadOnlyList<IReadOnlyDictionary<string, object?>>> ExecuteQueryAsync(
    string sql,
    IReadOnlyDictionary<string, object?>? parameters = null,
    CancellationToken cancellationToken = default);

// Method 2 — typed generic (recommended for application code)
Task<IReadOnlyList<T>> ExecuteQueryAsync<T>(
    string sql,
    IReadOnlyDictionary<string, object?>? parameters = null,
    CancellationToken cancellationToken = default)
    where T : class;

// Method 3 — scalar value
Task<T?> ExecuteScalarAsync<T>(
    string sql,
    IReadOnlyDictionary<string, object?>? parameters = null,
    CancellationToken cancellationToken = default);
```

### Column-to-Property Mapping

`ExecuteQueryAsync<T>` deserialises rows via a `System.Text.Json` round-trip:

| Databricks column | .NET property resolution |
|-------------------|--------------------------|
| `application_id`  | `[JsonPropertyName("application_id")]` or `ApplicationId` (case-insensitive) |
| `final_score`     | `[JsonPropertyName("final_score")]` or `FinalScore` |
| Any column name   | `PropertyNameCaseInsensitive = true` catches undecorated properties |

Use `[JsonPropertyName("column_name")]` on properties whose C# name differs from the Databricks column name (e.g. snake_case columns on PascalCase records).

### Parameter Injection

All parameters are passed as named placeholders to the Databricks SQL Statement API.  
**Never interpolate user input into the SQL string.** Always use the parameters dictionary:

```csharp
var results = await _databricks.ExecuteQueryAsync<VelocityRow>(
    sql: "SELECT * FROM gold.velocity_metrics WHERE ssn_hash = :ssn AND risk_band = :band",
    parameters: new Dictionary<string, object?>
    {
        ["ssn"]  = hashedSsn,
        ["band"] = "HIGH",
    },
    cancellationToken: ct);
```

### Type Mapping Table

| Databricks SQL type | C# target type |
|---------------------|----------------|
| `BIGINT`            | `long`, `long?` |
| `DOUBLE`            | `double`, `decimal` |
| `DECIMAL(18,6)`     | `decimal` |
| `STRING`            | `string` |
| `BOOLEAN`           | `bool` |
| `TIMESTAMP`         | `DateTimeOffset` |
| `DATE`              | `DateOnly`, `DateTime` |
| `ARRAY<STRING>`     | `List<string>` (requires custom converter) |

### Resilience Behaviour

The HTTP client is registered in `DependencyInjection.cs` with a **Polly v8** resilience pipeline named `"DatabricksSqlClient"`:

| Event | Policy |
|-------|--------|
| HTTP 503 / 429 | Retry × 3 with exponential back-off (2 s → 4 s → 8 s) |
| 50 % failures in 30 s | Circuit breaker opens for 60 s |
| All other HTTP errors | Propagated immediately — no retry |

---

## 37. Redis Score Writer Module

File: [`notebooks/redis_score_writer.py`](notebooks/redis_score_writer.py)

### Purpose

Standalone importable Python module that bridges the Databricks ML scoring pipeline (Notebook 04) to the Redis cache consumed by the .NET API.  
The module is written to be called from `foreachPartition` inside a Databricks notebook so each Spark executor opens its own Redis connection.

### Key Format and Value Schema

| Attribute | Value |
|-----------|-------|
| Redis key | `fraud:mlscore:{ssn_hash}` |
| Redis value | JSON string (see below) |
| TTL | 900 seconds (15 minutes) — matches `.NET RedisFraudScoreCache` |

```json
{
  "score": 0.931200,
  "model_version": "MortgageFraudDetector/v7",
  "computed_at": "2026-04-12T14:30:00Z"
}
```

### Class API

```python
from redis_score_writer import RedisScoreWriter, RedisWriterConfig

# Build config from Databricks secret scope (driver-side only)
config = RedisScoreWriter.config_from_secret_scope(
    scope="mortgage-fraud",
    host_key="redis-host",
    port_key="redis-port",
    password_key="redis-password",
    ttl_seconds=900,
    pipeline_batch_size=500,
)

writer = RedisScoreWriter(config)

# Write all partitions of a scored DataFrame
writer.write_dataframe(
    df=scored_df,
    ssn_hash_col="ssn_hash",
    score_col="ml_score",
    model_version="MortgageFraudDetector/v7",
)

# Spot-check a sample after the job
verification = writer.verify_sample(
    ssn_hashes=["abc123", "def456"],
    expected_model_version="MortgageFraudDetector/v7",
)
```

### Pipeline Batching

Commands are grouped into `pipeline_batch_size` (default 500) `SETEX` commands per pipeline and executed in a single round-trip.  
Memory on the executor is bounded because rows are flushed every `pipeline_batch_size` entries even within a single partition.

### Error Handling (Fail-Open)

Matching the `.NET RedisFraudScoreCache` design, the module is **fail-open**:

- Redis connection errors are logged but do not raise; the partition silently skips.
- Individual entry validation errors (bad score range, empty ssn_hash) skip that entry and continue.
- Pipeline execute errors skip the failed chunk; subsequent chunks proceed.

This ensures a Redis outage cannot block the ML scoring job or the Spark write to Delta.

### Configuration Reference

| `RedisWriterConfig` field | Default | Description |
|---------------------------|---------|-------------|
| `host` | — (required) | Azure Cache for Redis hostname |
| `port` | `6380` | TLS port for Azure Cache for Redis |
| `password` | `""` | Access key (retrieved from secret scope) |
| `use_ssl` | `True` | Matches Azure Cache TLS requirement |
| `ttl_seconds` | `900` | Must match `.NET RedisFraudScoreCache` TTL |
| `pipeline_batch_size` | `500` | SETEX commands per pipeline round-trip |
| `key_prefix` | `"fraud:mlscore:"` | Must match `.NET RedisFraudScoreCache.CacheKeyPrefix` |

---

## 38. Azure Functions CDF Webhook

### Architecture

```
Azure Databricks
  gold.fraud_score_history (Delta + CDF enabled)
          │
          │  table_changes() — version-based CDF read
          ▼
  MortgageFraud.Functions (Azure Functions isolated worker, .NET 8)
    CdfWebhookFunction (TimerTrigger 0 */5 * * * *)
          │
          │  POST /internal/fraud-alerts  {FraudAlertPayload}
          ▼
  MortgageFraud.API  →  ServiceBus / downstream alert consumers
          │
  Azure Table Storage  ←  watermark persistence (watermarks table)
```

### Project Structure

```
src/MortgageFraud.Functions/
├── MortgageFraud.Functions.csproj   # net8.0 isolated worker, AzureFunctionsVersion v4
├── Program.cs                        # HostBuilder DI: Databricks, TableServiceClient, Webhook HttpClient
├── local.settings.json               # Local dev config (never published)
├── Functions/
│   └── CdfWebhookFunction.cs         # TimerTrigger — CDF poll + webhook dispatch
└── Models/
    ├── WatermarkEntity.cs            # ITableEntity — Azure Table Storage watermark row
    └── FraudAlertPayload.cs          # Webhook POST body record
```

### Timer Schedule

`0 */5 * * * *` — fires every 5 minutes at second 0 (i.e. 00:00, 00:05, 00:10 …).  
Adjust in `CdfWebhookFunction.cs` for production SLA requirements.

### Watermark Mechanism

| Azure Table field | Type | Purpose |
|---|---|---|
| `PartitionKey` | `"cdf"` | Fixed — all CDF watermarks in one partition |
| `RowKey` | `"fraud_score_history"` | One row per Gold table |
| `LastProcessedVersion` | `long` | Highest `_commit_version` fully processed; `-1` on first run |
| `LastProcessedTimestamp` | `DateTimeOffset` | Audit — commit timestamp of last processed row |
| `LastRunAt` | `DateTimeOffset` | Wall-clock time of last successful watermark advance |
| `LastRunAlertCount` | `int` | Number of HIGH-risk alerts dispatched in the last run |

The CDF query uses:

```sql
SELECT ... FROM table_changes('gold.fraud_score_history', :start_version)
WHERE _change_type IN ('insert', 'update_postimage')
  AND risk_band = 'HIGH'
ORDER BY _commit_version ASC
```

`start_version = LastProcessedVersion + 1` on each invocation.

### Idempotency Guarantee

Each `FraudAlertPayload` includes the `CommitVersion` field.  
The webhook consumer at `/internal/fraud-alerts` MUST deduplicate on `(ApplicationId, CommitVersion)`.  
The watermark is advanced to `MAX(_commit_version)` **only after all POSTs succeed**.  
If any POST returns a non-retryable HTTP error, the dispatch loop stops and the watermark is not advanced — the failed row will be replayed on the next timer invocation.

### Required Configuration

| Key | Source | Description |
|-----|--------|-------------|
| `Databricks:Host` | App Setting / `local.settings.json` | `https://<workspace>.azuredatabricks.net` |
| `Databricks:WarehouseId` | App Setting | Serverless SQL warehouse ID |
| `FraudAlerts:WebhookBaseUrl` | App Setting | Base URL of the .NET API |
| `FraudAlerts:ApiKey` | App Setting (Key Vault ref) | Shared secret header `X-Api-Key` |
| `AzureTableStorage:ConnectionString` | App Setting | Azure Storage for watermark table |
| `AzureWebJobsStorage` | App Setting | Required by Azure Functions runtime |

### Adding to the Solution

The project is already registered in `MortgageFraudDetection.sln`.  
To build it locally:

```bash
dotnet restore src/MortgageFraud.Functions/MortgageFraud.Functions.csproj
dotnet build   src/MortgageFraud.Functions/MortgageFraud.Functions.csproj

# Run locally (requires Azurite for AzureWebJobsStorage)
cd src/MortgageFraud.Functions
func start
```

---

## Changelog

### v1.4.0 — April 12, 2026

**Integration Code — Part 5 release.** Full implementation of:

- ✅ `IDatabricksSqlClient` — extended with `ExecuteQueryAsync<T>` (typed generic via JSON round-trip) and `ExecuteScalarAsync<T>`
- ✅ `DatabricksSqlClient` — two new method implementations; zero breaking changes to existing callers
- ✅ `notebooks/redis_score_writer.py` — `RedisScoreWriter` class + `RedisWriterConfig` dataclass; pipelined `SETEX` batches; fail-open; `verify_sample` spot-check helper; `write_dataframe` via `foreachPartition`
- ✅ `src/MortgageFraud.Functions/` — Azure Functions isolated worker (.NET 8, v4): `CdfWebhookFunction` timer trigger, `WatermarkEntity` (Azure Table Storage), `FraudAlertPayload` record, full DI via `HostBuilder`
- ✅ `MortgageFraudDetection.sln` — `MortgageFraud.Functions` project added (GUID `F6A7B8C9-D0E1-2345-F012-456789012345`)
- ✅ README Sections 36–38: typed client API reference, Redis score writer module docs, Functions CDF webhook architecture



---

## 39. Unit Test Coverage

**Project:** `tests/MortgageFraud.UnitTests/`  
**Framework:** xUnit 2.9 + Moq 4.20 + FluentAssertions 6.12  
**Run command:** `dotnet test tests/MortgageFraud.UnitTests/`

### Test Files

| File | Class Under Test | Scenarios Covered |
|---|---|---|
| `FraudRules/RealTimeFraudRulesEngineTests.cs` | `RealTimeFraudRulesEngine` | 8 scenarios |
| `FraudRules/Rules/VelocityCheckRuleTests.cs` | `VelocityCheckRule` | 6 scenarios |
| `FraudRules/Rules/DuplicateSSNCheckRuleTests.cs` | `DuplicateSSNCheckRule` | 4 scenarios |
| `FraudRules/Rules/GeoAnomalyCheckRuleTests.cs` | `GeoAnomalyCheckRule` | 6 scenarios |
| `FraudRules/Rules/IncomeAnomalyCheckRuleTests.cs` | `IncomeAnomalyCheckRule` | 8 scenarios |
| `Scoring/CombinedRiskScorerTests.cs` | `CombinedRiskScorer` | 17 scenarios |
| `Messaging/OutboxRelayServiceTests.cs` | `OutboxRelayService` | 8 scenarios |

**Total unit tests: 57**

### RealTimeFraudRulesEngine Scenarios

| Test | Assertion |
|---|---|
| No rules → Low risk, score = 0 | Zero-rules guard |
| All rules not triggered → Low | Clean-pass path |
| 1 of 3 triggered (1.0) → `score = 1/3 ≈ 0.333` → Medium | Normalisation formula |
| 3 of 3 triggered → `score = 1.0` → High | Full-score path |
| Medium-contribution rule → score = 0.5 → Medium | Non-binary contribution |
| Faulting rule → fail-open, treated as not-triggered | Exception isolation |
| Cancellation token forwarded to each rule | Token propagation |
| TriggeredRules contains only triggered results | Result filtering |

### CombinedRiskScorer Scenarios

| Test | Input | Assertion |
|---|---|---|
| Null `rulesResult` | — | `ArgumentNullException` |
| ML absent | `rulesScore = 0.6` | `finalScore = 0.6`, `IsMlScorePending = true` |
| ML absent, Low | `rulesScore = 0.1` | `Low` band |
| ML absent, Medium | `rulesScore = 0.5` | `RequiresManualReview = true` |
| ML absent, High | `rulesScore = 0.9` | `High + RequiresManualReview` |
| ML present | `rules=0.4, ml=0.8` | `finalScore = (0.4×0.4)+(0.8×0.6) = 0.64` |
| ML present, Low | `rules=0.1, ml=0.1` | `Low`, no manual review |
| ML present, High | `rules=0.8, ml=0.9` | `High` |
| ML present, Medium | `rules=0.5, ml=0.4` | Medium, `RequiresManualReview = false` |
| Boundary: `score=0.3` | — | `Medium` (rule: `>= 0.3`) |
| Boundary: `score=0.7` | — | `Medium` (rule: `> 0.7` for High) |
| Score clamped | `rules=1.0, ml=1.0` | `FinalScore ∈ [0, 1]` |
| Explanation — ML present | — | Contains both score values |
| Explanation — ML absent | — | Contains "100%" |
| Explanation — triggered rules | VelocityCheck + DuplicateSSN | Rule names appear in explanation |
| IsMlScorePending true when null | `ml = null` | `IsMlScorePending = true` |
| IsMlScorePending false when non-null | `ml = 0.5` | `IsMlScorePending = false` |

### OutboxRelayService Scenarios

`ProcessBatchAsync` is reached via reflection to avoid a 5-second `PeriodicTimer` delay in tests.

| Test | Assertion |
|---|---|
| Empty batch | Publisher not called; `SaveChangesAsync` not called |
| Single successful message | Published once; `ProcessedAt` set; `Error = null` |
| Multiple messages | All published; all marked processed |
| Publish fails on one message | That message gets `Error`; subsequent messages still processed |
| Repository fetch fails | Publisher not called; no exception propagated |
| `SaveChangesAsync` fails | Exception swallowed; no test failure |
| `SaveChangesAsync` called after processing | Verified via mock |
| Empty batch → `SaveChanges` NOT called | Optimisation guard |

---

## 40. Integration Test Coverage

**Project:** `tests/MortgageFraud.IntegrationTests/`  
**Framework:** xUnit 2.9 + `Microsoft.AspNetCore.Mvc.Testing` 8.0 + FluentAssertions 6.12  
**Run command:** `dotnet test tests/MortgageFraud.IntegrationTests/`

### Infrastructure Replacements (WebApplicationFactory)

| Production Service | Test Replacement | File |
|---|---|---|
| `ApplicationDbContext` (SQL Server) | `UseInMemoryDatabase` (unique name per factory) | `MortgageFraudWebApplicationFactory.cs` |
| `IConnectionMultiplexer` (Redis) | `Mock.Of<IConnectionMultiplexer>()` | — |
| `IFraudScoreCache` | `NullFraudScoreCache` | `Stubs/NullFraudScoreCache.cs` |
| `ServiceBusSender` (Service Bus) | Removed | — |
| `IEventPublisher` | `NullEventPublisher` | `Stubs/NullEventPublisher.cs` |
| `IDatabricksSqlClient` | `StubDatabricksSqlClient` | `Stubs/StubDatabricksSqlClient.cs` |
| `ISsnHashingService` | `DeterministicSsnHashingService` (HMAC with fixed test key) | `Stubs/DeterministicSsnHashingService.cs` |
| JWT Bearer auth | `TestAuthHandler` | `Infrastructure/TestAuthHandler.cs` |
| `OutboxRelayService` (hosted service) | Removed (`RemoveAll<IHostedService>()`) | — |

**Authentication:** `TestAuthHandler.Roles` (static, per-test) controls which role claims the test user carries.

### Test Files

| File | Endpoint | Scenarios |
|---|---|---|
| `V1/MortgageApplicationControllerTests.cs` | POST/GET v1 | 8 scenarios |
| `V2/MortgageApplicationControllerTests.cs` | POST/GET v2 | 7 scenarios |
| `V2/FraudAnalyticsControllerTests.cs` | Analytics v2 | 9 scenarios |

**Total integration tests: 24**

### V1 Scenarios

| Test | Endpoint | Expected |
|---|---|---|
| Valid application → 201 | `POST /api/v1/applications` | 201 + `FraudDecisionResponse` |
| Location header set | `POST` | `Location` → `/fraud-score` |
| `Income = 0` → 400 | `POST` | 400 Bad Request |
| Missing required field → 400 | `POST` | 400 Bad Request |
| `IsMlScorePending = true` | `POST` | `true` (NullFraudScoreCache returns null) |
| Retrieve fraud score | `GET /{id}/fraud-score` | 200 OK |
| Unknown ID → 404 | `GET /{id}/fraud-score` | 404 Not Found |
| Retrieve audit trail | `GET /{id}/audit-trail` | 200 OK |

### V2 Scenarios

| Test | Endpoint | Expected |
|---|---|---|
| Valid application → 201 | `POST /api/v2/applications` | 201 + `FraudDecisionResponse` |
| Valid response shape | `POST` | `RiskBand ∈ {Low, Medium, High}`, `FinalScore ∈ [0,1]` |
| Duplicate SSN + address raises score | `POST` twice | Second `FinalScore ≥ first` |
| `LoanAmount = 0` → 400 | `POST` | 400 Bad Request |
| Fraud score GET | `GET /{id}/fraud-score` | 200 OK |
| Unknown ID → 404 | `GET /{id}/fraud-score` | 404 Not Found |
| Audit trail GET | `GET /{id}/audit-trail` | 200 OK |

### Analytics Scenarios

| Test | Endpoint | Expected |
|---|---|---|
| FraudAnalyst role → 200 | `GET /high-risk-patterns` | 200 OK |
| Admin role → 200 | `GET /high-risk-patterns` | 200 OK |
| No role → 403 | `GET /high-risk-patterns` | 403 Forbidden |
| Default `limit` parameter | `GET /high-risk-patterns` | 200 + non-null body |
| Custom `limit=10` | `GET /high-risk-patterns?limit=10` | 200 OK |
| FraudAnalyst → 200 | `GET /velocity-report` | 200 OK |
| No role → 403 | `GET /velocity-report` | 403 Forbidden |
| Custom parameters | `GET /velocity-report?windowMinutes=30&limit=50` | 200 OK |
| V1 route does not expose analytics | `GET /api/v1/analytics/...` | 404 or 405 |

---

## 41. Running the Tests

### Prerequisites

```bash
# Install .NET 8 SDK (includes test runner)
dotnet --version   # must be >= 8.0
```

### Run All Tests

```bash
# From solution root
dotnet test MortgageFraudDetection.sln
```

### Run Individual Test Projects

```bash
# Unit tests only
dotnet test tests/MortgageFraud.UnitTests/

# Integration tests only
dotnet test tests/MortgageFraud.IntegrationTests/
```

### Run with Coverage (Coverlet)

```bash
dotnet test MortgageFraudDetection.sln \
  --collect:"XPlat Code Coverage" \
  --results-directory ./TestResults
```

### Run Specific Test by Name

```bash
dotnet test --filter "FullyQualifiedName~CombinedRiskScorerTests"
dotnet test --filter "FullyQualifiedName~VelocityCheckRuleTests"
dotnet test --filter "FullyQualifiedName~OutboxRelayServiceTests"
```

### CI/CD Integration (GitHub Actions example)

```yaml
- name: Run Tests
  run: |
    dotnet test MortgageFraudDetection.sln \
      --configuration Release \
      --no-build \
      --collect:"XPlat Code Coverage" \
      --logger "trx;LogFileName=TestResults.trx"

- name: Upload Test Results
  uses: actions/upload-artifact@v4
  with:
    name: test-results
    path: '**/TestResults/*.trx'
```

### Integration Test Notes

- Integration tests use **`UseInMemoryDatabase`** — no SQL Server instance required.
- Each `MortgageFraudWebApplicationFactory` instance creates a uniquely named in-memory database, preventing state bleed between test classes.
- Redis, Service Bus, Databricks, and Azure Key Vault are all replaced with in-memory stubs — no Azure credentials required locally.
- `TestAuthHandler.Roles` is a static property set before each test to control role-based access control.
- `OutboxRelayService` and all other hosted services are removed from the test host to prevent background timers interfering with test assertions.

---

## Changelog

### v1.5.0 — April 12, 2026

**Testing — Part 6 release.** Full implementation of:

- ✅ `tests/MortgageFraud.UnitTests/` — xUnit + Moq + FluentAssertions; 57 tests across 7 files
- ✅ `RealTimeFraudRulesEngine` — 8 unit tests incl. fail-open exception isolation
- ✅ All 4 fraud rules — `VelocityCheck` (6), `DuplicateSSNCheck` (4), `GeoAnomalyCheck` (6), `IncomeAnomalyCheck` (8)
- ✅ `CombinedRiskScorer` — 17 unit tests covering ML-present/absent paths, all risk band thresholds, score clamping, explanation content
- ✅ `OutboxRelayService` — 8 unit tests via reflection on `ProcessBatchAsync`; covers fail-open, batch continuation on partial failure, SaveChanges optimisation
- ✅ `tests/MortgageFraud.IntegrationTests/` — `WebApplicationFactory<Program>`; 24 tests across 3 files
- ✅ `MortgageFraudWebApplicationFactory` — full infrastructure replacement (InMemory EF, null Redis/ServiceBus/Databricks, deterministic SSN hash, TestAuthHandler)
- ✅ V1 API tests: POST 201/400, GET 200/404 for fraud-score and audit-trail
- ✅ V2 API tests: same + duplicate-SSN risk escalation scenario
- ✅ Analytics tests: role-based access (FraudAnalyst + Admin → 200; no role → 403), v1 route absence
- ✅ `src/MortgageFraud.API/ProgramMarker.cs` — exposes `partial class Program` for `WebApplicationFactory<Program>`
- ✅ `src/MortgageFraud.API/Program.cs` — `ApplyMigrationsAsync` now calls `EnsureCreatedAsync` for non-relational providers
- ✅ `MortgageFraudDetection.sln` — both test projects registered (GUIDs `9C0D1E2F` and `0D1E2F3A`)
- ✅ README Sections 36–41 and v1.5.0 changelog

