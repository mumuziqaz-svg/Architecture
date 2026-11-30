# Software Requirements Specification (SRS)
## Project: High-Concurrency Real-Time Risk Control Engine (Radar Architecture Optimization)

### 1. Introduction
#### 1.1 Purpose
This document specifies the functional and non-functional requirements for the optimized **Radar Real-Time Risk Control Engine**, tailored specifically for high-concurrency online bank transfer scenarios. The objective is to eliminate synchronous bottlenecks, minimize network I/O latency, prevent in-memory data collisions, and avoid cascading failures between the Core Banking Transfer System and the risk engine.

#### 1.2 Scope
The system comprises two primary modules:
- **`radar-admin`**: Web-based management portal for configuring dynamic Groovy rules, managing static blacklists/whitelists, and querying historical audit logs.
- **`radar-engine`**: High-throughput, horizontally scalable execution units (Processing Units) responsible for ingesting transfer requests, evaluating local and dynamic rules, extracting real-time features, and dispatching audit logs asynchronously.

#### 1.3 Baseline System Overview & Refactoring Drivers
- **Open-Source Baseline Reference**: This project evolves from the open-source **Radar Real-Time Anti-Fraud Engine** (`wfh45678/radar`, GitHub: `https://github.com/wfh45678/radar`).
- **Original Positioning & Applicability**: Radar is a lightweight, general-purpose real-time decision engine built on **Spring Boot**, **Redis**, **MongoDB/Elasticsearch**, and **Groovy** dynamic scripting. It decouples risk rules from business applications across broad scenarios such as payment risk control, account login security, marketing anti-cheating, and pre-loan screening.
- **Architectural Bottlenecks in Bank Transfer Scenarios**: Applying Radar's baseline architecture directly to **high-concurrency real-time bank fund transfers** exposes critical architectural limitations:
  1. *Ingress & Serialization Overhead*: Legacy HTTP/1.1 + JSON interfaces introduce unnecessary payload bloat and latency at entry.
  2. *Synchronous Network Amplification*: Every request performs remote network queries to centralized Redis/data stores even for static blacklists and simple threshold rules.
  3. *Concurrent Data Collision*: Under burst traffic (e.g., fraudsters rapidly draining a hot account), concurrent updates to sliding-window counters cause race conditions and lost updates.
  4. *Cascading Failure Vulnerability*: Tight synchronous coupling without timeout boundaries allows risk engine slowdowns to block core banking transfers.
  5. *Critical-Path Logging Contention*: Synchronous persistence of execution audit logs directly degrades real-time decision throughput.

---

### 2. System Architecture & Data Flow
Inspired by **Space-Based Architecture** principles (in-memory processing units + distributed data grid), the risk evaluation pipeline follows a decoupled fast-path/slow-path design:
1. **Ingress & Context Encapsulation**: Core Banking invokes `radar-engine` via **gRPC**. `ContextBuilder` parses the Protobuf payload, validates mandatory fields, and initializes a standardized internal `Context` object.
2. **Local Pre-Filtering (Fast Path)**: Each `radar-engine` node evaluates static hard rules and deterministic blacklists/whitelists cached in **local JVM memory (Caffeine)** before making any external network calls.
3. **Real-Time Feature Extraction & Collision Control**: For transactions passing local pre-filtering, the feature service queries the distributed **Redis** memory grid using atomic operations to update sliding-window behavioral metrics without race conditions.
4. **Dynamic Rule & Model Evaluation**: The decision engine executes **Groovy dynamic rules** (persisted in **MySQL**, hot-reloaded into memory) to calculate a cumulative Risk Score.
5. **Immediate Response & Asynchronous Logging**: `radar-engine` immediately returns the decision (`PASS`, `CHALLENGE`, or `REJECT`) to Core Banking, while publishing full execution traces to **Kafka** for asynchronous ingestion into **Elasticsearch**.

---

### 3. Functional Requirements

#### FR-1: High-Speed RPC Ingress & Context Building
- **FR-1.1**: The system shall expose a **gRPC** service endpoint using Protocol Buffers (Protobuf) to receive synchronous risk evaluation requests from the Core Banking Transfer System.
- **FR-1.2**: `ContextBuilder` shall validate required transaction attributes (source account, target account, amount, timestamp, device ID, IP) and generate a unique `eventId` within a unified internal `Context` object.

#### FR-2: Local In-Memory Pre-Filtering & Data Synchronization
- **FR-2.1**: Each `radar-engine` node shall maintain an in-process local cache (**Caffeine**) storing deterministic blacklists, trusted whitelists, and static threshold rules.
- **FR-2.2**: Transactions matching local hard-reject rules or trusted whitelists shall short-circuit the pipeline immediately, bypassing remote Redis feature queries.
- **FR-2.3**: Updates made in `radar-admin` to static lists or Groovy rules shall broadcast invalidation events across all horizontally scaled `radar-engine` nodes within **5 seconds** to maintain cross-node data synchronization.

#### FR-3: Atomic Sliding-Window Aggregation & Collision Resolution
- **FR-3.1**: Concurrent updates to shared sliding-window counters (e.g., 10-minute transfer velocity for the same account) shall be serialized atomically in the distributed memory grid (**Redis**) to prevent concurrent data collisions and lost updates.
- **FR-3.2**: The engine shall aggregate risk scores across all triggered Groovy rules and map the total score to configurable thresholds (`PASS`, `CHALLENGE`, `REJECT`).

#### FR-4: Circuit Breaking & Tiered Graceful Degradation
- **FR-4.1**: The Core Banking client boundary shall enforce a strict **50ms timeout** and an automated **Circuit Breaker** when invoking `radar-engine`.
- **FR-4.2**: Upon timeout or circuit-open state, the system shall execute tiered fallback logic based on transaction amount:
  * **Low-Value Transfers** (below configurable threshold): Default to **Fail-Open (`PASS`)** to preserve user experience and payment availability.
  * **High-Value Transfers** (at or above threshold): Downgrade to **Secondary Verification (`CHALLENGE`)** via SMS OTP or biometric facial recognition.

#### FR-5: Asynchronous Audit Logging & Search
- **FR-5.1**: Upon decision completion, `radar-engine` shall publish complete audit payloads (input context, triggered rules, individual rule scores, final decision) to a **Kafka** topic without blocking the gRPC response thread.
- **FR-5.2**: Background Kafka consumers shall consume audit events and index them into **Elasticsearch** to support sub-second regulatory compliance queries.

---

### 4. Non-Functional Requirements (NFRs) & Scalability Tiers

#### 4.1 Core Quality Attribute Targets
| NFR ID | Category | Requirement Specification |
| :--- | :--- | :--- |
| **NFR-1** | **Latency** | P99 end-to-end risk evaluation latency shall remain **under 30ms** under normal load; hard timeout enforced at **50ms**. |
| **NFR-2** | **Throughput** | Support **≥ 10,000 TPS** sustained peak concurrency during payroll cycles or promotional events. |
| **NFR-3** | **Availability** | Core transfer path availability of **99.999%** guaranteed via Circuit Breaker isolation and Fail-Open/Challenge degradation. |
| **NFR-4** | **Consistency & Sync** | Eventual consistency of **≤ 5 seconds** for cross-node rule/list synchronization; strict atomic serialization for sliding-window counters. |
| **NFR-5** | **Data Durability** | Zero loss of regulatory audit logs guaranteed via Kafka disk persistence and consumer offset commits prior to Elasticsearch indexing. |

#### 4.2 Load Scaling Progression Matrix (1k → 10k → 1M Users)
| Load Tier | Simulated Load | Primary Bottleneck in Baseline | Optimized System Behavior & Mitigation | Linked SRS / ADR |
| :--- | :--- | :--- | :--- | :--- |
| **Tier 1: Normal** | **1,000 Users** (~500 TPS) | Minimal; baseline handles traffic with occasional GC pauses. | Full pipeline runs smoothly (`P99 < 15ms`); 80% static rules filtered locally in Caffeine. | `FR-1`, `FR-2`, `ADR-001`, `ADR-002` |
| **Tier 2: Peak** | **10,000 Users** (~10,000 TPS) | HTTP/JSON overhead, Redis connection saturation, synchronous ES logging blocks threads. | **gRPC** multiplexing absorbs connections; **Caffeine** shields Redis from static queries; **Kafka** buffers audit spikes. | `NFR-1`, `NFR-2`, `ADR-001`, `ADR-004` |
| **Tier 3: Extreme Burst** | **1,000,000 Users** (50,000+ TPS / Hot-Account Attack) | Severe **data collision** on hot account counters; Redis CPU saturation; cascading timeouts. | **Redis Lua atomic scripts** prevent counter collisions; **50ms Circuit Breaker** sheds excess load via Fail-Open / Step-Up Auth. | `FR-3.1`, `FR-4.2`, `NFR-3`, `ADR-003`, `ADR-006` |
