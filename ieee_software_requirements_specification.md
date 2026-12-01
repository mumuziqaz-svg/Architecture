# Software Architecture Specification (SAS)
## Project: High-Concurrency Real-Time Risk Control Engine (Radar Architecture Optimization)

### Document Control
| Version | Date | Author(s) | Status |
| :--- | :--- | :--- | :--- |
| 1.0 | 2026-12-01 | [Team Members] | Final Architecture Specification for Defense |

---

### 1. Architectural Representation & Baseline Context
#### 1.1 Purpose & Scope
This Software Architecture Specification (SAS) provides a comprehensive architectural overview of the refactored **Radar Real-Time Risk Control Engine** (`wfh45678/radar`), utilizing multiple architectural views (Kruchten’s 4+1 View Model) to depict how the system satisfies high-concurrency, low-latency, and fault-tolerant requirements for Core Banking fund transfers.

#### 1.2 Architectural Style & Patterns Adopted
To overcome the synchronous bottlenecks of the monolithic Spring Boot baseline, the target architecture synthesizes four foundational architectural styles:
1. **Space-Based Architecture (SBA)**: Horizontally scalable, stateless `radar-engine` Processing Units holding in-process JVM memory (`Caffeine`) paired with a distributed in-memory data grid (`Redis`).
2. **Pipes and Filters (Fast-Path / Slow-Path)**: A two-stage evaluation pipeline where L1 local pre-filtering short-circuits ~80% of static checks before hitting L2 dynamic scoring.
3. **Event-Driven Architecture (EDA)**: Decoupling post-decision audit logging via `Apache Kafka` and synchronizing cross-node caches via `Pub/Sub`.
4. **Circuit Breaker & Bulkhead Isolation**: Enforcing a hard 50ms timeout boundary with risk-tiered graceful degradation (`Fail-Open` vs. `Step-Up 2FA`).

---

### 2. Use-Case View (+1 View: Architecturally Significant Scenarios)
The architecture is driven by three primary architecturally significant use cases:
- **UC-01: Normal Real-Time Transfer Clearance (`< 30ms`)**: Core Banking invokes `radar-engine` via gRPC; static blacklists/whitelists resolve in L1 Caffeine (`< 1ms`), while dynamic behavioral rules evaluate via Redis atomic counters and Groovy scripts.
- **UC-02: Burst Traffic & Hot-Account Collision (`1M Users / 50k+ TPS`)**: Hundreds of concurrent transfers target a single beneficiary account within 1 second; Redis Lua scripts serialize sliding-window updates in strict FIFO order without race conditions.
- **UC-03: Downstream Degradation & Fault Isolation (`> 50ms Timeout`)**: Under extreme saturation, the 50ms Circuit Breaker trips open—auto-approving (`PASS`) low-value transfers while downgrading high-value transfers to `CHALLENGE` (SMS OTP / Face ID).

---

### 3. Logical View (Component & Connector Architecture)
#### 3.1 Subsystem Decomposition
The system is partitioned into four logical zones:
1. **Ingress & Resilience Gateway (`Zone 1`)**:
   - `gRPC Protobuf Server`: Handles multiplexed HTTP/2 binary streams.
   - `CircuitBreakerGuard`: Enforces the 50ms SLA and executes tiered fallback routing.
2. **Decision Processing Unit (`Zone 2: radar-engine`)**:
   - `ContextBuilder`: Deserializes Protobuf payloads, validates fields, and constructs the immutable `EvaluationContext`.
   - `LocalFastPathFilter (Caffeine)`: Evaluates deterministic blacklists, whitelists, and hard amount caps in local JVM heap.
   - `DynamicRuleEngine (Groovy)`: Compiles and executes hot-reloaded Groovy scripts to compute cumulative risk scores.
3. **In-Memory Data Grid & Event Bus (`Zone 3`)**:
   - `RedisDataGrid`: Hosts sliding-window velocity counters and executes single-threaded Lua scripts for atomic updates.
   - `KafkaAuditProducer`: Dispatches non-blocking `AuditEvent` messages post-decision.
4. **Control Plane & Polyglot Persistence (`Zone 4: radar-admin`)**:
   - `RuleManagementService`: CRUD interface persisting versioned Groovy rules to `MySQL` and broadcasting cache invalidation events via `Pub/Sub`.
   - `AuditIndexer`: Kafka consumer group batch-indexing compliance trails into `Elasticsearch`.

#### 3.2 Core Data Model (Key Entities)
- **`TransferEvent` (Ingress DTO)**: `{ eventId, sourceAcct, targetAcct, amount, currency, timestamp, clientIp, deviceId }`
- **`RuleDefinition` (MySQL Entity)**: `{ ruleId, version, groovyScript, riskWeight, ruleType [STATIC|DYNAMIC], status }`
- **`DecisionVerdict` (Egress DTO)**: `{ eventId, verdict [PASS|CHALLENGE|REJECT], totalScore, triggeredRules[], processingTimeMs }`

---

### 4. Process & Concurrency View (Runtime Behavior & Synchronization)
#### 4.1 Concurrency & Threading Model
- **Non-Blocking Netty Event Loops (gRPC)**: Incoming HTTP/2 requests are handled by Netty I/O threads and dispatched to a bounded worker thread pool (`radar-engine`), preventing thread starvation.
- **Lock-Free L1 Reads**: `Caffeine` uses striped non-blocking concurrent hash tables (`W-TinyLFU`), allowing thousands of threads to read static blacklists concurrently with zero lock contention.

#### 4.2 Data Collision Resolution (FIFO Serialization)
When multiple `radar-engine` nodes concurrently evaluate transfers to the same hot account:
- Standard `GET` $\rightarrow$ `CHECK` $\rightarrow$ `INCR` cycles cause lost updates (data collisions).
- **Architectural Resolution**: All sliding-window mutations are encapsulated inside a single **Redis Lua script** (`EVALSHA`). Because Redis executes Lua scripts atomically on a single command thread, conflicting updates for the same account key are naturally serialized in **FIFO order** without distributed locks.

#### 4.3 Cross-Node Cache Synchronization
- Upon rule modification in `radar-admin`, a lightweight invalidation message `{ ruleId, action, version }` is published to a **Redis Pub/Sub** channel.
- All subscribed `radar-engine` nodes asynchronously evict and reload the updated rule/list into Caffeine within **≤ 5 seconds**, backed by a 60-second safety TTL.

---

### 5. Deployment & Physical View (Operating Environments)
#### 5.1 Multi-Environment Topology
- **Compute Tier (Kubernetes Cluster)**:
  - `radar-engine` deployed as stateless pods (`4 vCPU, 8 GB RAM`, OpenJDK 17 with ZGC) configured with Horizontal Pod Autoscaling (HPA) scaling from **4 pods (1k users)** up to **64+ pods (1M users)**.
  - `radar-admin` deployed as a separate high-availability pod pair isolated from public traffic.
- **Network & Security**:
  - Deployed inside an air-gapped Core Banking private VPC with **mTLS (TLS 1.3)** enforced between Core Banking services and `radar-engine` gRPC endpoints.
- **Storage Tier**:
  - **MySQL 8.0**: Primary-Replica HA cluster (semi-sync replication).
  - **Redis 7.x Cluster**: 6-node cluster (3 masters, 3 replicas) across availability zones.
  - **Kafka 3.x & Elasticsearch 8.x**: Dedicated 3-broker Kafka cluster feeding a 5-node Elasticsearch hot-warm cluster for 5-year regulatory audit retention.

---

### 6. Quality Attribute Scenarios (ATAM Evaluation Matrix)
To rigorously validate architectural fitness, the following concrete quality attribute scenarios govern the design:

| Quality Attribute | Stimulus Source & Stimulus | Environment | Architectural Response | Response Measure |
| :--- | :--- | :--- | :--- | :--- |
| **Performance (Latency)** | Core Banking submits 10,000 concurrent transfer requests/sec via gRPC. | Peak payroll load; 80% normal traffic, 20% complex checks. | L1 Caffeine short-circuits static rules locally; L2 queries Redis atomically; Kafka offloads logs. | **P99 latency < 30 ms**; L1 fast-path **< 1 ms** (`ADR-001`, `ADR-002`, `ADR-004`). |
| **Concurrency Integrity** | 500 concurrent transfers target a single beneficiary account within 1 second. | 1,000,000-user burst / coordinated fraud attack. | Redis executes atomic Lua sliding-window scripts in FIFO order per account key. | **0% lost counter updates**; zero distributed lock deadlocks (`ADR-006`). |
| **Availability & Resilience** | Redis network partition or engine saturation pushes latency above 50ms. | Extreme overload or partial infrastructure failure. | Circuit Breaker trips open at 50ms; routes low-value to `PASS` and high-value to `Step-Up 2FA`. | Core Banking availability maintained at **99.999%**; **0% cascading failures** (`ADR-003`). |
| **Modifiability & Sync** | Risk analyst updates a fraud threshold rule in `radar-admin` during live traffic. | Production cluster with 32 active `radar-engine` pods. | MySQL persists new rule version; Redis Pub/Sub broadcasts invalidation to all pods. | All nodes synchronize new rule within **≤ 5 seconds** with **zero downtime** (`ADR-006`). |
