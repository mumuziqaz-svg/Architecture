# Software Requirements Specification (SRS)
## Project: High-Concurrency Real-Time Risk Control Engine (Radar Architecture Optimization)

### Document Control
| Version | Date | Author(s) | Description |
| :--- | :--- | :--- | :--- |
| 1.0 | 2026-11-17 | [Team Members] | Initial baseline specification based on `wfh45678/radar`. |
| 2.0 | 2026-12-01 | [Team Members] | Added gRPC ingress, Caffeine L1 fast-path, 50ms Circuit Breaker, Kafka async audit, atomic collision control, and 1k–1M scalability tiers. |

---

### 1. Introduction
#### 1.1 Purpose
This document specifies the complete functional, non-functional, and interface requirements for the refactored **Radar Real-Time Risk Control Engine**, tailored for high-concurrency online core banking fund transfers. It serves as the authoritative architectural contract for design validation and final defense.

#### 1.2 Scope
The system comprises two primary modules:
- **`radar-admin`**: Web-based management portal for configuring dynamic Groovy rules, managing static blacklists/whitelists, and querying historical audit logs.
- **`radar-engine`**: Horizontally scalable, stateless execution units (Processing Units) responsible for ingesting transfer requests, evaluating local and dynamic rules, extracting real-time features, and dispatching audit logs asynchronously.

#### 1.3 Baseline System Overview & Refactoring Drivers
- **Open-Source Baseline Reference**: Evolves from the open-source **Radar Real-Time Anti-Fraud Engine** (`wfh45678/radar`, GitHub: `https://github.com/wfh45678/radar`).
- **Original Positioning**: A lightweight, general-purpose anti-fraud engine built on **Spring Boot 2.2.5**, **MySQL**, **Redis**, **Elasticsearch 7.11.2**, and **Groovy 2.4.6** dynamic scripts.
- **Architectural Bottlenecks in Bank Transfer Scenarios**:
  1. *Ingress & Serialization Overhead*: Legacy HTTP/1.1 + JSON interfaces introduce head-of-line blocking and parsing latency.
  2. *Synchronous Network Amplification*: Remote network round-trips to centralized Redis occur even for static blacklists.
  3. *Concurrent Data Collision*: Burst transfers targeting a single hot account cause race conditions on sliding-window counters.
  4. *Cascading Failure Vulnerability*: Synchronous coupling without timeout boundaries allows risk engine latency spikes to paralyze core banking transfers.
  5. *Critical-Path Logging Contention*: Synchronous audit log writes contend with real-time decision threads.

#### 1.4 Definitions, Acronyms, and Abbreviations
| Term / Acronym | Definition |
| :--- | :--- |
| **TPS** | Transactions Per Second (throughput metric). |
| **P99 Latency** | 99th percentile response time; 99% of requests complete faster than this threshold. |
| **Fail-Open** | Graceful degradation policy that approves (`PASS`) transactions when the risk engine is unreachable or times out. |
| **Step-Up 2FA** | Secondary identity verification (`CHALLENGE`) triggered via SMS OTP or biometric Face ID for high-value transfers during degradation. |
| **Processing Unit** | Self-contained, horizontally scalable engine instance combining local in-memory state (`Caffeine`) and rule execution (`Space-Based Architecture`). |

---

### 2. Overall Description & Operating Environments
#### 2.1 System Architecture & Data Flow
Inspired by **Space-Based Architecture**, the evaluation pipeline separates fast-path and slow-path execution:
1. **Ingress & Resilience**: Core Banking invokes `radar-engine` via **gRPC** wrapped in a **50ms Circuit Breaker**. `ContextBuilder` parses the Protobuf payload into an internal `Context` object.
2. **L1 Local Pre-Filtering (Fast Path)**: Evaluates static hard rules and deterministic blacklists/whitelists in **local JVM memory (Caffeine)** (`< 1ms`), short-circuiting ~80% of traffic without remote I/O.
3. **L2 Atomic Feature Extraction & Scoring (Slow Path)**: Queries the distributed **Redis Data Grid** using atomic **Lua scripts** for sliding-window counters, then evaluates hot-reloaded **Groovy** rules to compute a cumulative risk score.
4. **Immediate Response & Async Audit**: Returns `PASS`, `CHALLENGE`, or `REJECT` immediately while publishing execution traces to **Kafka** for asynchronous batch indexing into **Elasticsearch**.

#### 2.2 Operating Environments & Deployment Constraints
* *(Addressing multi-environment operational requirements)*
- **Runtime Environment**: OpenJDK 17+ (with ZGC/G1GC tuned for sub-10ms garbage collection pauses) running inside containerized **Kubernetes (K8s)** pods with Horizontal Pod Autoscaling (HPA).
- **Network Environment**: Internal private banking VPC with dedicated low-latency HTTP/2 service mesh (`< 1ms` intra-cluster RTT) and TLS 1.3 mutual authentication (mTLS).
- **Storage Infrastructure**:
  - **MySQL 8.0**: Primary-Replica cluster with semi-synchronous replication for ACID rule persistence.
  - **Redis 7.x Cluster**: In-memory data grid deployed across availability zones for atomic sliding-window counters and Pub/Sub broadcasting.
  - **Apache Kafka 3.x & Elasticsearch 8.x**: Multi-broker log streaming and distributed search cluster for regulatory audit retention (minimum 5-year compliance retention).

#### 2.3 Assumptions and Dependencies
- **Upstream Payload Accuracy**: Core Banking guarantees valid account identifiers, device fingerprints, and accurate transaction timestamps in incoming gRPC requests.
- **Clock Synchronization**: All `radar-engine` nodes and Redis instances are synchronized via NTP (`< 5ms` drift) to ensure accurate sliding-window calculations.

---

### 3. External Interface Requirements
#### 3.1 Core Banking Ingress Interface (gRPC / Protobuf)
- **Protocol**: gRPC over HTTP/2 (`RiskEvaluationService.EvaluateTransfer`).
- **Input Schema (`TransferRequest`)**: `event_id` (string), `source_account` (string), `target_account` (string), `amount` (int64, in minor currency units), `currency` (string), `timestamp_ms` (int64), `client_ip` (string), `device_id` (string).
- **Output Schema (`RiskDecisionResponse`)**: `event_id` (string), `verdict` (enum: `PASS`, `CHALLENGE`, `REJECT`), `risk_score` (int32), `triggered_rule_ids` (repeated string), `latency_ms` (int32).

#### 3.2 Administrative Management Interface (`radar-admin`)
- **Protocol**: HTTPS RESTful JSON API secured via OAuth2 / RBAC for risk analysts to manage Groovy scripts, static lists, and query audit logs.

---

### 4. Functional Requirements

#### FR-1: High-Speed RPC Ingress & Context Building
- **FR-1.1**: The system shall expose a **gRPC** endpoint using Protocol Buffers to receive synchronous risk evaluation requests from Core Banking.
- **FR-1.2**: `ContextBuilder` shall validate mandatory transaction attributes and initialize a standardized internal `Context` object.

#### FR-2: Local In-Memory Pre-Filtering & Cross-Node Synchronization
- **FR-2.1**: Each `radar-engine` processing unit shall maintain a local **Caffeine** cache storing deterministic blacklists, whitelists, and static hard limits.
- **FR-2.2**: Transactions matching local hard-reject rules or whitelists shall short-circuit immediately (`< 1ms`), bypassing remote Redis queries.
- **FR-2.3**: Rule or list updates in `radar-admin` shall broadcast invalidation events via **Pub/Sub** to synchronize all `radar-engine` local caches within **≤ 5 seconds**.

#### FR-3: Atomic Sliding-Window Aggregation & Dynamic Scoring
- **FR-3.1**: Concurrent updates to shared sliding-window counters (e.g., 10-minute transfer velocity) shall execute atomically via **Redis Lua scripts** in strict FIFO order to prevent concurrent data collisions.
- **FR-3.2**: The engine shall evaluate active **Groovy** rules (hot-reloaded from MySQL) and map cumulative scores to `PASS`, `CHALLENGE`, or `REJECT`.

#### FR-4: Circuit Breaking & Tiered Graceful Degradation
- **FR-4.1**: The Core Banking client boundary shall enforce a **50ms timeout** and an automated **Circuit Breaker** when calling `radar-engine`.
- **FR-4.2**: Upon timeout or circuit-open state, the system shall apply tiered degradation:
  * **Low-Value Transfers** (`< configurable threshold`): **Fail-Open (`PASS`)** to preserve payment continuity.
  * **High-Value Transfers** (`≥ configurable threshold`): Downgrade to **Step-Up 2FA (`CHALLENGE`)** via SMS OTP or Face ID.

#### FR-5: Asynchronous Audit Logging & Compliance Search
- **FR-5.1**: `radar-engine` shall publish complete execution traces to **Kafka** asynchronously without blocking the gRPC response thread.
- **FR-5.2**: Background consumers shall batch-index audit records into **Elasticsearch** for regulatory queries and dispute resolution.

---

### 5. Non-Functional Requirements (NFRs) & Scalability Tiers

#### 5.1 Core Quality Attribute Targets
| NFR ID | Category | Requirement Specification |
| :--- | :--- | :--- |
| **NFR-1** | **Latency** | P99 end-to-end risk evaluation latency **< 30ms** under normal load; hard timeout enforced at **50ms**. |
| **NFR-2** | **Throughput** | Sustain **≥ 10,000 TPS** peak concurrency during payroll cycles or promotional events. |
| **NFR-3** | **Availability** | Core transfer path availability of **99.999%** guaranteed via Circuit Breaker isolation and tiered degradation. |
| **NFR-4** | **Consistency** | Cross-node cache sync within **≤ 5 seconds**; strict atomic serialization for sliding-window counters. |
| **NFR-5** | **Durability** | Zero loss of regulatory audit logs via Kafka disk persistence and committed consumer offsets. |

#### 5.2 Load Scaling Simulation Matrix (`1k` → `10k` → `1M` Users)
| Load Tier | Simulated Load | Primary Bottleneck in Baseline | Optimized System Behavior & Mitigation | Linked SRS / ADR |
| :--- | :--- | :--- | :--- | :--- |
| **Tier 1: Normal** | **1,000 Users** (~500 TPS) | Occasional GC pauses; baseline handles load adequately. | Full pipeline runs smoothly (`P99 < 15ms`); 80% static rules filtered locally in Caffeine. | `FR-1`, `FR-2`, `ADR-001`, `ADR-002` |
| **Tier 2: Peak** | **10,000 Users** (~10,000 TPS) | HTTP/JSON overhead, Redis connection saturation, synchronous ES logging blocks threads. | **gRPC** multiplexing absorbs connections; **Caffeine** shields Redis; **Kafka** buffers audit spikes. | `NFR-1`, `NFR-2`, `ADR-001`, `ADR-004` |
| **Tier 3: Extreme Burst** | **1,000,000 Users** (50,000+ TPS / Fraud Attack) | Severe **data collision** on hot account counters; Redis CPU saturation; cascading timeouts. | **Redis Lua atomic scripts** prevent counter collisions; **50ms Circuit Breaker** sheds excess load—**0% Core Banking downtime**. | `FR-3.1`, `FR-4.2`, `NFR-3`, `ADR-003`, `ADR-006` |
