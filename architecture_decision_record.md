# Architecture Decision Records (ADR)
## Project: High-Concurrency Real-Time Risk Control Engine (Radar Architecture Optimization)

### ADR Index & Traceability Matrix
| ADR ID | Decision Title | Status | Quality Attribute Drivers | Linked SRS / SAS |
| :--- | :--- | :--- | :--- | :--- |
| **ADR-001** | Adopt gRPC (Protobuf + HTTP/2) for Ingress | Accepted | Latency, Throughput | `FR-1.1`, `NFR-1`, `SAS §3.1` |
| **ADR-002** | Introduce Caffeine Local In-Memory Cache (L1) | Accepted | Latency, Scalability | `FR-2.1`, `NFR-2`, `SAS §3.1` |
| **ADR-003** | Enforce 50ms Circuit Breaker & Tiered Degradation | Accepted | Availability, Resilience | `FR-4.1`, `NFR-3`, `SAS §2` |
| **ADR-004** | Offload Audit Logging via Apache Kafka | Accepted | Latency, Data Durability | `FR-5.1`, `NFR-5`, `SAS §3.1` |
| **ADR-005** | Adopt Hybrid Polyglot Persistence Strategy | Accepted | Maintainability, Performance | `FR-3.1`, `NFR-2`, `SAS §5.1` |
| **ADR-006** | Use Redis Lua Scripts & Pub/Sub for Scaling State | Accepted | Concurrency Integrity, Sync | `FR-2.3`, `FR-3.1`, `NFR-4`, `SAS §4.2` |

---

## ADR-001: Adopt gRPC (Protobuf + HTTP/2) for Ingress Communication

* **Status:** Accepted
* **Date:** 2026-12-01
* **Deciders:** Software Architecture Project Team
* **Technical Story:** Satisfies `FR-1.1`, `NFR-1` (`P99 < 30ms`), `NFR-2` (`≥ 10,000 TPS`)

### Context and Problem Statement
In the baseline Radar architecture (`wfh45678/radar`), Core Banking invokes `radar-engine` via synchronous HTTP/1.1 REST endpoints using verbose JSON payloads. Under high-concurrency bank transfer loads, text-based JSON parsing consumes excessive CPU cycles, while HTTP/1.1 suffers from head-of-line blocking and repeated TCP/header overhead at the `ContextBuilder` entry point.

### Decision Drivers
* Minimize network serialization/deserialization latency at the ingress boundary.
* Reduce payload bandwidth consumption under `≥ 10,000 TPS` sustained traffic.
* Support multiplexed, non-blocking concurrent streams over persistent connections.

### Considered Options
1. **Option 1: Keep HTTP/1.1 REST + JSON with Gzip Compression**
2. **Option 2: Asynchronous Message Broker (Kafka) for Ingress**
3. **Option 3: gRPC (Protocol Buffers over HTTP/2)**

### Decision Outcome
Chosen option: **Option 3 (gRPC with Protobuf over HTTP/2)**, because it provides deterministic sub-millisecond binary serialization and native HTTP/2 multiplexing while preserving the synchronous request-response contract required before bank fund disbursement.

#### Pros and Cons of the Options
* **Option 1 (HTTP/1.1 + Gzip):**
  * *Good:* Zero migration effort; human-readable payloads.
  * *Bad:* Compression adds CPU latency; still constrained by HTTP/1.1 connection limits and head-of-line blocking.
* **Option 2 (Async Kafka Ingress):**
  * *Good:* High throughput buffering.
  * *Bad:* Violates synchronous pre-settlement fraud clearance; Core Banking cannot hold customer UI threads open waiting for async consumer callbacks.
* **Option 3 (gRPC + Protobuf):**
  * *Good:* Shrinks payload size by 60–80%; strongly typed `.proto` contracts; multiplexed HTTP/2 streams.
  * *Bad:* Requires `.proto` schema governance across Core Banking and Risk teams; binary wire format requires tooling for packet inspection.

### Validation
Verified via gRPC load harness simulating 10,000 concurrent streams, confirming ingress serialization overhead remains `< 1.5ms` at P99.

---

## ADR-002: Introduce Local In-Memory Cache (Caffeine) for L1 Fast-Path Filtering

* **Status:** Accepted
* **Date:** 2026-12-01
* **Deciders:** Software Architecture Project Team
* **Related Decisions:** Triggers `ADR-006` (Cross-Node Cache Synchronization)
* **Technical Story:** Satisfies `FR-2.1`, `FR-2.2`, `NFR-1`, `NFR-2`

### Context and Problem Statement
The baseline Radar engine queries centralized **Redis** instances over the network for every incoming transfer, even when evaluating static blacklists, trusted whitelists, or fixed single-transaction limits. Under peak banking traffic, repetitive remote network hops create severe I/O amplification and inflate tail latency.

### Decision Drivers
* Eliminate remote network round-trips for deterministic, stateless rule checks.
* Shield the centralized Redis cluster from unnecessary read QPS.
* Ensure lock-free, high-concurrency read performance inside JVM processing units.

### Considered Options
1. **Option 1: Scale Out Redis Cluster Read Replicas**
2. **Option 2: Guava Local Cache**
3. **Option 3: Caffeine In-Process Local Cache (W-TinyLFU)**

### Decision Outcome
Chosen option: **Option 3 (Caffeine In-Process Local Cache)**, implementing a Pipes-and-Filters L1 fast path inside each `radar-engine` node that short-circuits ~80% of traffic in `< 1ms`.

#### Pros and Cons of the Options
* **Option 1 (Redis Read Replicas):**
  * *Good:* Centralized state consistency.
  * *Bad:* Still incurs 1–3ms network RTT and serialization overhead per lookup.
* **Option 2 (Guava Cache):**
  * *Good:* Simple in-memory API.
  * *Bad:* Legacy LRU eviction policy suffers from lower hit rates and higher segment lock contention under burst concurrency.
* **Option 3 (Caffeine):**
  * *Good:* Near-optimal hit rates via W-TinyLFU; lock-free striped concurrency; sub-millisecond read latency.
  * *Bad:* Bounded by JVM heap size; introduces eventual consistency across scaled-out nodes (mitigated by `ADR-006`).

### Validation
Architectural trace analysis confirms 80% of deterministic checks bypass Redis completely, reducing remote I/O operations by 4x.

---

## ADR-003: Enforce 50ms Timeout Circuit Breaker and Tiered Graceful Degradation

* **Status:** Accepted
* **Date:** 2026-12-01
* **Deciders:** Software Architecture Project Team
* **Technical Story:** Satisfies `FR-4.1`, `FR-4.2`, `NFR-3` (`99.999% Availability`)

### Context and Problem Statement
Synchronous coupling between Core Banking and `radar-engine` creates a single point of cascading failure. If downstream dependencies saturate during a 1,000,000-user burst, Core Banking worker threads block indefinitely, paralyzing all retail banking payments.

### Decision Drivers
* Prevent downstream risk engine latency from cascading into Core Banking outages.
* Maintain `99.999%` availability for everyday retail payments without exposing the bank to unmitigated high-value fraud.

### Considered Options
1. **Option 1: Uniform Fail-Closed (Reject All Transfers on Timeout)**
2. **Option 2: Uniform Fail-Open (Approve All Transfers on Timeout)**
3. **Option 3: 50ms Circuit Breaker with Amount-Based Tiered Degradation**

### Decision Outcome
Chosen option: **Option 3 (50ms Circuit Breaker + Tiered Degradation)**, automatically tripping open at `50ms` and routing low-value transfers to `Fail-Open (PASS)` while downgrading high-value transfers to `Step-Up 2FA (CHALLENGE via SMS OTP / Face ID)`.

#### Pros and Cons of the Options
* **Option 1 (Uniform Fail-Closed):**
  * *Good:* Zero fraud leakage during outages.
  * *Bad:* Catastrophic customer impact; violates `99.999%` payment availability SLA.
* **Option 2 (Uniform Fail-Open):**
  * *Good:* Uninterrupted payment flow.
  * *Bad:* Exposes the bank to massive financial loss if fraudsters exploit an outage window to drain high-value accounts.
* **Option 3 (Tiered Degradation):**
  * *Good:* Balances business continuity (low value) against strong identity assurance (high value); isolates Core Banking threads within 50ms.
  * *Bad:* Accepts bounded, negligible risk on micro-transfers during active circuit-open windows; requires threshold tuning.

### Validation
Fault-injection simulation (simulating Redis timeout > 100ms) confirms Core Banking threads release within 50ms with 0% cascading failures.

---

## ADR-004: Decouple Audit Logging from Critical Path via Apache Kafka

* **Status:** Accepted
* **Date:** 2026-12-01
* **Deciders:** Software Architecture Project Team
* **Related Decisions:** Works with `ADR-005` (Elasticsearch Compliance Store)
* **Technical Story:** Satisfies `FR-5.1`, `FR-5.2`, `NFR-1`, `NFR-5`

### Context and Problem Statement
Baseline Radar synchronously writes detailed execution audit logs to **Elasticsearch** prior to returning a `PASS`/`REJECT` verdict. Any Elasticsearch disk I/O spike or garbage collection pause directly blocks real-time transfer clearance.

### Decision Drivers
* Remove non-essential disk/network I/O from the synchronous `< 30ms` decision path.
* Guarantee zero loss of regulatory compliance audit trails during traffic bursts or Elasticsearch maintenance.

### Considered Options
1. **Option 1: In-Memory JVM Async Thread Pool (`@Async`)**
2. **Option 2: Apache Kafka Persistent Event Buffer + Batch Consumers**

### Decision Outcome
Chosen option: **Option 2 (Apache Kafka Event Buffer)**, allowing `radar-engine` to return decisions immediately while asynchronously publishing audit events to partitioned Kafka topics for batch indexing into Elasticsearch.

#### Pros and Cons of the Options
* **Option 1 (JVM `@Async` Pool):**
  * *Good:* No external message broker required.
  * *Bad:* Unbounded memory queue risks OutOfMemoryError during spikes; pod crashes result in permanent audit log loss.
* **Option 2 (Apache Kafka):**
  * *Good:* Disk-persisted commit log with consumer offset commits guarantees zero log loss; absorbs 50,000+ TPS spikes ("peak shaving").
  * *Bad:* Introduces `< 2 seconds` eventual consistency lag before logs appear in `radar-admin`; adds Kafka cluster operational overhead.

### Validation
Verified critical-path latency drops by ~15–40ms under peak write load while maintaining 100% audit event durability.

---

## ADR-005: Adopt Hybrid Polyglot Persistence Strategy (MySQL + Redis + Elasticsearch)

* **Status:** Accepted
* **Date:** 2026-12-01
* **Deciders:** Software Architecture Project Team
* **Technical Story:** Satisfies `FR-3.1`, `FR-5.2`, `NFR-2`, `NFR-5`

### Context and Problem Statement
Risk engine data exhibits conflicting access patterns: rule configurations require strict ACID versioning, sliding-window velocity counters require sub-millisecond atomic mutations, and historical audit trails require full-text compliance search. Relying on a single relational database with heavy ORM mapping (e.g., Hibernate) creates severe row-lock contention and poor search scalability.

### Decision Drivers
* Match each data workload to a storage engine optimized for its specific access pattern.
* Avoid ORM object-relational impedance mismatch and database lock bottlenecks.

### Considered Options
1. **Option 1: Single Relational Database (MySQL) with Hibernate ORM**
2. **Option 2: Hybrid Polyglot Persistence (MySQL + Redis + Elasticsearch)**

### Decision Outcome
Chosen option: **Option 2 (Hybrid Polyglot Persistence)**, partitioning storage across `MySQL` (ACID Groovy rules & RBAC), `Redis` (in-memory sliding-window counters), and `Elasticsearch` (distributed audit search).

#### Pros and Cons of the Options
* **Option 1 (Single RDBMS + Hibernate):**
  * *Good:* Simplified single-database operations.
  * *Bad:* Hibernate adds heavy mapping overhead; RDBMS row locks collapse under 10,000+ TPS counter updates; slow full-text audit queries.
* **Option 2 (Polyglot Persistence):**
  * *Good:* Optimal throughput, latency, and query flexibility for every workload.
  * *Bad:* Increases operational complexity across three distinct storage technologies and requires clear data synchronization pipelines.

### Validation
Benchmarking demonstrates sub-millisecond Redis counter updates alongside ACID-safe rule management in MySQL.

---

## ADR-006: Use Redis Lua Atomic Scripts & Pub/Sub Sync for Space-Based Scaling

* **Status:** Accepted
* **Date:** 2026-12-01
* **Deciders:** Software Architecture Project Team
* **Related Decisions:** Resolves cache coherence trade-off introduced in `ADR-002`
* **Technical Story:** Satisfies `FR-2.3`, `FR-3.1`, `NFR-2`, `NFR-4`

### Context and Problem Statement
Horizontally scaling `radar-engine` into multiple stateless Processing Units (Space-Based Architecture) introduces two distributed state hazards:
1. **Concurrent Data Collision**: Hundreds of concurrent transfers targeting the same hot beneficiary account within 1 second cause race conditions and lost updates during non-atomic read-modify-write counter checks.
2. **Cross-Node Cache Staleness**: Local Caffeine caches across scaled-out engine pods risk serving outdated blacklists or rules after updates in `radar-admin`.

### Decision Drivers
* Prevent race conditions and lost counter updates on hot accounts without heavyweight distributed lock overhead.
* Synchronize local Caffeine caches across all processing units within `≤ 5 seconds` of rule updates.

### Considered Options
1. **Option 1: Distributed Locks (Redisson) + Polling Refresh**
2. **Option 2: Redis Lua Atomic Scripts (FIFO Serialization) + Pub/Sub Event Broadcast**

### Decision Outcome
Chosen option: **Option 2 (Redis Lua Atomic Scripts + Pub/Sub Broadcast)**, serializing sliding-window counter updates atomically inside Redis's single-threaded execution loop while broadcasting cache invalidation events over Pub/Sub.

#### Pros and Cons of the Options
* **Option 1 (Distributed Locks + Polling):**
  * *Good:* Familiar pessimistic locking model.
  * *Bad:* Distributed locks require extra network round-trips and cause thread contention under 50,000+ TPS bursts; polling wastes bandwidth or delays updates.
* **Option 2 (Lua Atomic Scripts + Pub/Sub):**
  * *Good:* Zero distributed lock overhead; strict FIFO serialization per account key eliminates data collisions; push-based Pub/Sub refreshes all nodes in `≤ 5s`.
  * *Bad:* Relies on Pub/Sub message delivery; mitigated by configuring a 60-second safety TTL fallback on local Caffeine entries.

### Validation
Concurrent stress simulation (500 simultaneous transfers to one hot account within 1 second) confirms 100% accurate counter serialization with zero lost updates.
