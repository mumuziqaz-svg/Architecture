# Architecture Decision Record (ADR)
## Project: Radar Real-Time Risk Control Engine — High-Concurrency Optimization

---

### Baseline System Context & Architectural Drivers
- **Baseline Reference**: Radar Open-Source Real-Time Risk Engine (`wfh45678/radar`, GitHub: `https://github.com/wfh45678/radar`)
- **System Positioning**: Lightweight, general-purpose real-time anti-fraud engine built on Spring Boot, MySQL, Redis, Elasticsearch, and Groovy.
- **Refactoring Drivers**: Adapting Radar to **High-Concurrency Core Banking Fund Transfers** requires resolving five core bottlenecks: HTTP/JSON ingress overhead, remote Redis I/O amplification, hot-account concurrent data collisions, cascading failure risks, and synchronous audit logging contention.

---

### ADR-001: Replace HTTP/1.1 REST with gRPC (Protobuf + HTTP/2) for Ingress Communication
- **Status**: Accepted
- **Date**: 2026-12-01
- **Deciders**: Software Architecture Project Team
- **Traceability**: Satisfies `FR-1.1`, `NFR-1`, `NFR-2`
- **Context**: In high-concurrency bank transfer scenarios, the legacy HTTP/1.1 REST interface relies on verbose JSON text serialization and suffers from head-of-line blocking and repeated TCP/header overhead at the entry point (`ContextBuilder`).
- **Considered Options**:
  1. *Keep HTTP/1.1 + JSON with Gzip compression*: Insufficient; compression adds CPU overhead while still suffering from HTTP/1.1 head-of-line blocking.
  2. *Asynchronous Message Queue (Kafka) for Ingress*: Unsuitable; fund transfers require synchronous pre-settlement approval before disbursing money.
  3. *gRPC (Protobuf + HTTP/2)*: Binary serialization with multiplexed persistent streams.
- **Decision**: Replace internal service-to-service HTTP REST endpoints between Core Banking and `radar-engine` with **gRPC** over **HTTP/2**, using **Protocol Buffers (Protobuf)**.
- **Consequences**:
  * **Positive**: Reduces payload size by ~60–80%, accelerates serialization, and enables multiplexed concurrent requests over persistent connections.
  * **Negative**: Requires `.proto` schema governance across Core Banking and Risk teams; binary payloads are not human-readable during raw packet inspection.

---

### ADR-002: Introduce Local In-Memory Cache (Caffeine) for Static Rules & Hot Lists
- **Status**: Accepted
- **Date**: 2026-12-01
- **Deciders**: Software Architecture Project Team
- **Traceability**: Satisfies `FR-2.1`, `FR-2.2`, `NFR-1`, `NFR-2`
- **Context**: The baseline Radar engine queries external **Redis** over the network for every incoming transaction, creating network I/O bottlenecks for static blacklists and simple threshold rules.
- **Considered Options**:
  1. *Scale up Redis Cluster only*: Still incurs network RTT (~1–3ms per hop) and serialization overhead on every request.
  2. *Guava Cache*: Legacy library with inferior hit-rate eviction algorithms and higher lock contention under high concurrency compared to Caffeine.
  3. *Caffeine In-Process Cache*: Modern W-TinyLFU eviction policy with near-optimal hit rates and minimal lock contention.
- **Decision**: Embed an in-process **Caffeine** local memory cache inside each `radar-engine` processing unit to store deterministic blacklists/whitelists and static rules.
- **Consequences**:
  * **Positive**: Eliminates network hops (`< 1ms` local access) for ~80% of traffic, reducing Redis QPS dramatically.
  * **Negative**: Bounded by JVM heap capacity; requires cross-node cache invalidation (`ADR-006`).

---

### ADR-003: Implement 50ms Timeout Circuit Breaker and Tiered Degradation
- **Status**: Accepted
- **Date**: 2026-12-01
- **Deciders**: Software Architecture Project Team
- **Traceability**: Satisfies `FR-4.1`, `FR-4.2`, `NFR-3`
- **Context**: Tight synchronous coupling between Core Banking and Radar creates a cascading failure risk: if `radar-engine` saturates under 1M-user bursts, Core Banking threads block indefinitely.
- **Considered Options**:
  1. *Uniform Fail-Closed (Reject all transfers on timeout)*: Protects against fraud but violates `99.999%` availability and blocks millions of legitimate retail payments.
  2. *Uniform Fail-Open (Approve all transfers on timeout)*: Preserves availability but exposes the bank to catastrophic high-value fraud losses during outages.
  3. *50ms Circuit Breaker with Amount-Based Tiered Degradation*: Splits fallback behavior by financial risk exposure.
- **Decision**: Wrap the `radar-engine` boundary with a **Circuit Breaker** (`50ms` hard timeout) and **tiered degradation**:
  1. *Low-value transfers*: **Fail-Open (`PASS`)** to maintain payment continuity.
  2. *High-value transfers*: Fallback to **Step-Up 2FA (`CHALLENGE` via SMS OTP / Face ID)**.
- **Consequences**:
  * **Positive**: Isolates Core Banking from downstream outages while balancing payment continuity against financial security.
  * **Negative**: Introduces bounded, negligible risk exposure on small-value transfers during circuit-open windows.

---

### ADR-004: Decouple Audit Logging from the Critical Path via Kafka to Elasticsearch
- **Status**: Accepted
- **Date**: 2026-12-01
- **Deciders**: Software Architecture Project Team
- **Traceability**: Satisfies `FR-5.1`, `FR-5.2`, `NFR-1`, `NFR-5`
- **Context**: Legacy Radar synchronously writes execution audit logs directly to **Elasticsearch** before returning a decision, allowing disk I/O spikes to block transaction responses.
- **Considered Options**:
  1. *In-memory async thread pool (`@Async`) inside `radar-engine`*: Risks permanent log loss if a pod crashes before flushing, violating banking compliance.
  2. *Apache Kafka Event Buffer + Batch Indexing*: Persistent, partitioned commit log decoupling decision latency from Elasticsearch indexing.
- **Decision**: Publish audit records asynchronously to **Apache Kafka** immediately upon scoring, with background consumers batch-indexing into **Elasticsearch**.
- **Consequences**:
  * **Positive**: Removes Elasticsearch latency from the critical path, absorbs traffic bursts, and guarantees zero audit loss.
  * **Negative**: Introduces `< 2s` eventual consistency lag before logs become searchable; adds Kafka operational overhead.

---

### ADR-005: Hybrid Polyglot Persistence Strategy (MySQL + Redis + Elasticsearch)
- **Status**: Accepted
- **Date**: 2026-12-01
- **Deciders**: Software Architecture Project Team
- **Traceability**: Satisfies `FR-3.1`, `FR-5.2`, `NFR-2`, `NFR-5`
- **Context**: Different risk engine workloads have conflicting requirements regarding ACID durability, sub-millisecond counter updates, and full-text audit search.
- **Considered Options**:
  1. *Single Relational Database with Heavy ORM (e.g., Hibernate)*: High object-relational mapping overhead, row-lock contention on sliding windows, and poor full-text search performance at scale.
  2. *Hybrid Polyglot Persistence*: Dedicated storage engine per access pattern.
- **Decision**: Adopt a three-tier storage architecture: **MySQL** (ACID Groovy rules & metadata), **Redis** (in-memory sliding-window counters), and **Elasticsearch** (distributed compliance audit search).
- **Consequences**:
  * **Positive**: Optimizes performance and scalability for each distinct workload while avoiding ORM bottlenecks.
  * **Negative**: Requires maintaining three persistence technologies and clear synchronization pipelines.

---

### ADR-006: Atomic Counter Serialization & Pub/Sub Cache Sync for Horizontal Scaling
- **Status**: Accepted
- **Date**: 2026-12-01
- **Deciders**: Software Architecture Project Team
- **Traceability**: Satisfies `FR-2.3`, `FR-3.1`, `NFR-2`, `NFR-4`
- **Context**: Scaling `radar-engine` horizontally into multiple processing units (Space-Based Architecture) creates two distributed state challenges: concurrent **data collisions** when hundreds of transfers hit a single hot account within 1 second, and **cache staleness** across local Caffeine instances.
- **Considered Options**:
  1. *Distributed Locks (e.g., Redisson) around Read-Modify-Write*: High network round-trip overhead and lock contention under 50,000+ TPS bursts.
  2. *Redis Lua Atomic Scripts + Pub/Sub Cache Invalidation*: Lock-free single-threaded execution in Redis combined with event-driven cache broadcasting.
- **Decision**:
  1. **Collision Control**: Execute sliding-window counter increments and checks inside **Redis** via **Lua atomic scripts**, enforcing strict FIFO serialization per account key.
  2. **Cross-Node Sync**: Broadcast rule/list changes from `radar-admin` via **Redis Pub/Sub**, refreshing all `radar-engine` local caches within **≤ 5 seconds**.
- **Consequences**:
  * **Positive**: Eliminates race conditions and lost counter updates without distributed lock overhead while keeping horizontally scaled processing units synchronized.
  * **Negative**: Mitigates potential Pub/Sub packet drops by configuring a 60-second safety TTL fallback on Caffeine cache entries.
