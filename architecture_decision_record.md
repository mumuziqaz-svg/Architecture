# Architecture Decision Record (ADR)
## Project: Radar Real-Time Risk Control Engine — High-Concurrency Optimization

---

### Baseline System Context & Problem Statement
- **Baseline Reference**: Radar Open-Source Real-Time Risk Engine (`wfh45678/radar`, GitHub: `https://github.com/wfh45678/radar`)
- **System Positioning & Scope**: Radar is a lightweight, general-purpose real-time anti-fraud decision engine designed for small-to-medium financial technology platforms. It decouples risk policy management from business applications by evaluating incoming transaction events against dynamically compiled **Groovy** rules. Its baseline architecture comprises `radar-admin` and `radar-engine`, backed by **Spring Boot**, **MySQL**, **Redis**, and **MongoDB/Elasticsearch**.
- **Domain Adaptation & Refactoring Drivers**: Applying Radar's baseline architecture directly to **High-Concurrency Real-Time Bank Fund Transfers** exposes severe quality attribute bottlenecks:
  1. **Ingress Serialization Overhead**: HTTP/1.1 + JSON text payloads introduce avoidable network latency.
  2. **Network I/O Amplification**: Repetitive remote Redis queries for static blacklists inflate tail latency.
  3. **Concurrent Data Collision**: Simultaneous transfers targeting the same hot account cause race conditions when updating sliding-window counters.
  4. **Cascading Failure Risk**: Tight synchronous coupling without timeout boundaries paralyzes core banking transfers during risk engine slowdowns.
  5. **Critical-Path Logging Contention**: Synchronous audit persistence blocks real-time `PASS`/`REJECT` responses.

---

### ADR-001: Replace HTTP/1.1 REST with gRPC (Protobuf + HTTP/2) for Ingress Communication
- **Status**: Accepted
- **Traceability**: Satisfies `FR-1.1`, `NFR-1`, `NFR-2`
- **Context**: In high-concurrency bank transfer scenarios, the legacy HTTP/1.1 REST interface relies on verbose JSON text serialization and suffers from head-of-line blocking and repeated TCP/header overhead at the entry point (`ContextBuilder`).
- **Decision**: Replace internal service-to-service HTTP REST endpoints between Core Banking and `radar-engine` with **gRPC** over **HTTP/2**, using **Protocol Buffers (Protobuf)** for binary serialization.
- **Consequences**:
  * **Positive**: Reduces payload size by ~60–80%, accelerates serialization/deserialization, and enables multiplexed concurrent requests over persistent HTTP/2 connections.
  * **Negative**: Requires `.proto` schema governance across teams; binary payloads are not directly human-readable during raw packet inspection.

---

### ADR-002: Introduce Local In-Memory Cache (Caffeine) for Static Rules & Hot Lists
- **Status**: Accepted
- **Traceability**: Satisfies `FR-2.1`, `FR-2.2`, `NFR-1`, `NFR-2`
- **Context**: The baseline Radar engine queries external **Redis** instances over the network for every incoming transaction. Under high concurrency, repetitive network round-trips for static blacklists and simple threshold checks create network I/O bottlenecks.
- **Decision**: Embed an in-process **Caffeine** local memory cache inside each `radar-engine` processing unit to store deterministic blacklists/whitelists and static Groovy rules.
- **Consequences**:
  * **Positive**: Eliminates network hops (nanosecond-level local access) for obvious high-risk or whitelisted transfers, reducing Redis QPS by up to 80%.
  * **Negative**: Bounded by JVM heap capacity; requires cross-node cache synchronization (addressed in `ADR-006`).

---

### ADR-003: Implement 50ms Timeout Circuit Breaker and Tiered Degradation
- **Status**: Accepted
- **Traceability**: Satisfies `FR-4.1`, `FR-4.2`, `NFR-3`
- **Context**: The original synchronous coupling between Core Banking and Radar creates a single point of cascading failure: if Redis experiences jitter or `radar-engine` saturates under 1M-user bursts, Core Banking threads block indefinitely.
- **Decision**: Wrap the `radar-engine` invocation boundary with a **Circuit Breaker** configured with a strict **50ms timeout** and a **tiered degradation strategy**:
  1. *Low-value transactions*: **Fail-Open** (auto-approve to maintain payment continuity).
  2. *High-value transactions*: Fallback to **Step-Up Authentication** (SMS OTP / facial recognition).
- **Consequences**:
  * **Positive**: Completely isolates Core Banking from risk engine outages while balancing business continuity against financial security.
  * **Negative**: Introduces minor controlled risk exposure on small-value transfers during active circuit-open windows.

---

### ADR-004: Decouple Audit Logging from the Critical Path via Kafka to Elasticsearch
- **Status**: Accepted
- **Traceability**: Satisfies `FR-5.1`, `FR-5.2`, `NFR-1`, `NFR-5`
- **Context**: Legacy Radar synchronously writes detailed execution audit logs directly to **Elasticsearch** before returning a decision. Any disk I/O spike or indexing slowdown in Elasticsearch directly blocks transaction responses.
- **Decision**: Separate the real-time decision path from post-transaction persistence by introducing **Apache Kafka** as an asynchronous buffer. `radar-engine` returns the decision immediately and publishes the audit record to Kafka, where background consumers batch-index logs into Elasticsearch.
- **Consequences**:
  * **Positive**: Removes Elasticsearch write latency from the critical path, absorbs traffic spikes ("peak shaving"), and guarantees zero log loss.
  * **Negative**: Introduces eventual consistency (< 1–2 seconds delay) before audit logs become searchable in `radar-admin`; adds Kafka operational overhead.

---

### ADR-005: Hybrid Polyglot Persistence Strategy (MySQL + Redis + Elasticsearch)
- **Status**: Accepted
- **Traceability**: Satisfies `FR-3.1`, `FR-5.2`, `NFR-2`, `NFR-5`
- **Context**: Different data types within a risk engine have conflicting requirements regarding ACID durability, sub-millisecond access, and full-text searchability.
- **Decision**: Adopt a dedicated three-tier storage architecture:
  * **MySQL**: Authoritative relational store for Groovy rule definitions, versioning, and RBAC configurations requiring ACID transactions.
  * **Redis**: Distributed in-memory key-value grid for high-frequency real-time sliding-window counters.
  * **Elasticsearch**: Distributed document search engine for massive-scale historical audit logs and compliance queries.
- **Consequences**:
  * **Positive**: Each workload runs on a storage engine optimized for its exact access pattern.
  * **Negative**: Requires maintaining three distinct persistence technologies and clear data synchronization pipelines.

---

### ADR-006: Atomic Counter Serialization & Pub/Sub Cache Sync for Horizontal Scaling
- **Status**: Accepted
- **Traceability**: Satisfies `FR-2.3`, `FR-3.1`, `NFR-2`, `NFR-4`
- **Context**: When horizontally scaling `radar-engine` into multiple stateless processing units (inspired by Space-Based Architecture) to handle 10k–1M concurrent users, two data consistency challenges arise:
  1. **Data Collision**: Hundreds of concurrent transfers targeting the same hot account within a 1-second window cause race conditions if multiple nodes perform non-atomic read-modify-write updates on sliding-window counters.
  2. **Cache Synchronization**: Local Caffeine caches across scaled-out engine nodes risk serving stale blacklists or rules after updates in `radar-admin`.
- **Decision**:
  1. **Collision Resolution**: Execute all sliding-window counter increments and threshold checks inside **Redis** using single-threaded **Lua atomic scripts** (enforcing strict FIFO serialization per account key).
  2. **Cross-Node Data Synchronization**: Implement an event-driven **Redis Pub/Sub (or Kafka broadcast)** invalidation channel so `radar-admin` rule updates automatically refresh local Caffeine caches across all `radar-engine` nodes within 5 seconds.
- **Consequences**:
  * **Positive**: Eliminates race conditions and lost counter updates under extreme concurrency while keeping distributed processing units synchronized without heavyweight distributed locks.
  * **Negative**: Relies on Pub/Sub message delivery reliability; mitigated by a short TTL fallback (e.g., 60s) on local Caffeine entries.
