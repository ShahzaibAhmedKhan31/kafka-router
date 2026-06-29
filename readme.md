# Kafka Router — Project Documentation

## Table of Contents

1. Project Overview
2. Who Is This For
3. The Problem This Solves
4. High Level Architecture
5. How It Works — Step by Step
6. Connection State Management
7. Event Lifecycle
8. Failure Scenarios
9. Fallback System
10. API Reference
11. Configuration Reference
12. Project Structure
13. How To Run

---

## 1. Project Overview

Kafka Router is a **production-grade Node.js event routing gateway** that sits between your event producers and any number of Kafka brokers across multiple environments.

It was built with one non-negotiable principle:

> **Every event that enters the system must be delivered. No exceptions.**

To achieve this, it introduces a **dual persistence layer** — Redis Streams as the primary buffer and the file system as the fallback — ensuring that no event is ever lost regardless of what component goes down and when.

While the reference implementation demonstrates routing to two Kafka environments (Dev and Prod), the architecture is **fully environment-agnostic**. Thanks to its factory-based dispatcher design and configuration-driven approach, you can extend it to route events to any number of Kafka brokers — staging, QA, regional clusters, tenant-specific brokers, or any custom topology your infrastructure demands — without changing the core routing logic.

At its core, Kafka Router solves five fundamental problems:

- **Durability** — Events are always persisted before a success response is returned
- **Resilience** — The system handles Redis failures, Kafka broker failures, and network issues gracefully
- **Order** — Events are delivered to every Kafka broker in the exact FIFO order they were received
- **Visibility** — A real time health check endpoint exposes the state of every component in the system
- **Simplicity** — Producers send to one place. The router handles everything else.

## 2. Who Is This For

| Use Case | How Kafka Router Helps |
|---|---|
| Multi-environment event delivery | Route every event to Dev, Staging, QA, and Prod simultaneously |
| High availability event ingestion | Never lose an event even during infrastructure failures |
| Decoupled microservices | Producers do not need to know about Kafka topology |
| Regulated industries | Every event is persisted and traceable with full DLQ support |
| Teams scaling their Kafka infrastructure | Add new brokers without touching producers |

---

---

## 3. The Problem This Solves

### The Traditional Problem

In most systems, event producers talk directly to Kafka brokers. This creates several problems that become critical at scale.

```mermaid
graph TD
    subgraph Traditional["Traditional Direct Approach — Fragile"]
        P1["Producer"] -->|Must know all brokers| DK["Dev Kafka"]
        P1 -->|Must know all brokers| PK["Prod Kafka"]
        P1 -->|Must know all brokers| SK["Staging Kafka"]
        P1 -->|Must know all brokers| QK["QA Kafka"]

        DK -->|Broker goes down| Lost1["❌ Event Lost"]
        PK -->|Broker goes down| Lost2["❌ Event Lost"]
    end
```

Problems with this approach:

| Problem | Impact |
|---|---|
| Producer must know every broker address | Tight coupling between producers and infrastructure |
| No retry mechanism | Any broker downtime means lost events |
| No ordering guarantee across brokers | Events arrive out of order |
| No visibility | No way to know what is in flight or what failed |
| Scaling means changing producers | Adding a new environment requires updating every producer |
| No fallback | If the network blips, the event is gone |

---

### The Kafka Router Solution

Kafka Router decouples producers from brokers entirely and introduces a reliable, ordered, persistent routing layer in between.

```mermaid
graph TD
    subgraph Producers["Any Producer"]
        P1["Service A"]
        P2["Service B"]
        P3["Service C"]
    end

    subgraph Router["Kafka Router — One Entry Point"]
        API["POST /events"]
        Buffer["Dual Persistence Layer\nRedis Streams + File System"]
        Dispatchers["Environment Dispatchers\nOne per Kafka broker"]
    end

    subgraph Brokers["Any Number of Kafka Brokers"]
        DK["Dev Kafka"]
        PK["Prod Kafka"]
        SK["Staging Kafka"]
        QK["QA Kafka"]
        RK["Any Other Kafka"]
    end

    P1 --> API
    P2 --> API
    P3 --> API

    API --> Buffer
    Buffer --> Dispatchers

    Dispatchers -->|Independent delivery| DK
    Dispatchers -->|Independent delivery| PK
    Dispatchers -->|Independent delivery| SK
    Dispatchers -->|Independent delivery| QK
    Dispatchers -->|Independent delivery| RK
```

---

### How It Changes Everything

| Concern | Without Kafka Router | With Kafka Router |
|---|---|---|
| Producer knowledge | Must know every broker | Sends to one endpoint only |
| Broker goes down | Event is lost | Event stays buffered until broker recovers |
| Redis goes down | No buffer | Falls back to file system automatically |
| Adding a new environment | Update every producer | Add one dispatcher and one config value |
| Event ordering | Not guaranteed | FIFO guaranteed per environment |
| Failed events | Lost forever | Moved to Dead Letter Queue with full context |
| System visibility | No insight | Real time health check for every component |
| Delivery guarantee | At most once | At least once with retry and DLQ |

---

### The Factory Pattern — Unlimited Environments

The dispatcher is built as a **factory function**. This means adding a new Kafka environment is not a code change — it is a configuration change.

To go from two environments to four:

```javascript
// Current — two environments
const devDispatcher = createDispatcher('dev');
const prodDispatcher = createDispatcher('prod');

// Extended — four environments, same code
const devDispatcher = createDispatcher('dev');
const prodDispatcher = createDispatcher('prod');
const stagingDispatcher = createDispatcher('staging');
const qaDispatcher = createDispatcher('qa');
```

Each dispatcher:
- Runs completely independently
- Has its own retry state
- Has its own DLQ
- Has its own connection state tracked in the health check
- Does not affect any other dispatcher if it fails

This means one broker being down never blocks delivery to other brokers.

---


## 4. High Level Architecture

```mermaid
graph TD
    Producer["Event Producer\n(Any Client)"]

    subgraph KafkaRouter["Kafka Router — Node.js Application"]
        API["Ingress API\nPOST /events"]
        State["Central State Manager"]
        Health["Health Check\nGET /health"]

        subgraph Fallback["Fallback Layer"]
            FileSystem["File System\n./data/*.json"]
            Flusher["Background Flusher"]
        end

        subgraph Redis["Redis Streams"]
            DevStream["dev-stream"]
            ProdStream["prod-stream"]
            DevDLQ["dev-dlq"]
            ProdDLQ["prod-dlq"]
        end

        subgraph Dispatchers["Kafka Dispatchers"]
            DevDispatcher["Dev Dispatcher"]
            ProdDispatcher["Prod Dispatcher"]
        end
    end

    DevKafka["Dev Kafka\nlocalhost:9092"]
    ProdKafka["Prod Kafka\nlocalhost:9094"]

    Producer -->|POST /events| API
    API -->|Redis up + no fallback queue| DevStream
    API -->|Redis up + no fallback queue| ProdStream
    API -->|Redis down or fallback queue not empty| FileSystem

    Flusher -->|Flush in FIFO order when Redis up| DevStream
    Flusher -->|Flush in FIFO order when Redis up| ProdStream

    DevDispatcher -->|Read FIFO| DevStream
    ProdDispatcher -->|Read FIFO| ProdStream

    DevDispatcher -->|Publish| DevKafka
    ProdDispatcher -->|Publish| ProdKafka

    DevDispatcher -->|After max retries| DevDLQ
    ProdDispatcher -->|After max retries| ProdDLQ

    State -->|Read| Health
```

## 5. Component Breakdown

### Ingress API (`src/routes/ingressRoute.js`)

The entry point for all events. Decides where to store each event based on current system state.

```mermaid
flowchart TD
    A[POST /events received] --> B{Body empty?}
    B -->|YES| C[Return 400]
    B -->|NO| D{File system has pending events?}
    D -->|YES| E[Write to file system]
    E --> F[Return 200 - storage: fallback]
    D -->|NO| G{Redis connected?}
    G -->|NO| E
    G -->|YES| H[Write to dev-stream and prod-stream]
    H --> I{Write successful?}
    I -->|YES| J[Return 200 - storage: redis]
    I -->|NO| E
```

---

### Central State Manager (`src/state/index.js`)

Single source of truth for all connection states. Every component updates this. Health check reads from this.

```mermaid
graph TD
    subgraph State["Central State Object"]
        RS["redis\n status\n lastConnectedAt\n lastDisconnectedAt\n retryCount"]
        KD["kafka.dev\n status\n lastConnectedAt\n lastDisconnectedAt\n retryCount"]
        KP["kafka.prod\n status\n lastConnectedAt\n lastDisconnectedAt\n retryCount"]
        SD["streams.dev\n pending\n dlqCount"]
        SP["streams.prod\n pending\n dlqCount"]
        FB["fallback\n pendingEvents\n isFlushing"]
    end

    RedisConn["Redis Connection\nManager"] -->|setRedisConnected\nsetRedisDisconnected\nsetRedisRetrying| RS
    KafkaConn["Kafka Connection\nManager"] -->|setKafkaConnected\nsetKafkaDisconnected\nsetKafkaRetrying| KD
    KafkaConn -->|setKafkaConnected\nsetKafkaDisconnected\nsetKafkaRetrying| KP
    DevDisp["Dev Dispatcher"] -->|setStreamPending\nincrementDLQ| SD
    ProdDisp["Prod Dispatcher"] -->|setStreamPending\nincrementDLQ| SP
    Flusher["Flusher"] -->|setFallbackPending\nsetFallbackFlushing| FB
    Health["GET /health"] -->|getState| State
```

---

### Redis Connection Manager (`src/connections/redis.js`)

Manages the Redis connection lifecycle using `ioredis`. Handles automatic reconnection.

```mermaid
stateDiagram-v2
    [*] --> Disconnected
    Disconnected --> Retrying: connectRedis called
    Retrying --> Retrying: Connection attempt fails\nretryStrategy fires\nretryCount++
    Retrying --> Connected: ready event fires\nAuthentication success
    Connected --> Disconnected: close event fires
    Disconnected --> Retrying: ioredis auto retries
```

---

### Kafka Connection Manager (`src/connections/kafka.js`)

Manages two independent Kafka producer connections. Each environment retries independently.

```mermaid
stateDiagram-v2
    [*] --> Retrying
    Retrying --> Verifying: producer.connect() succeeds
    Verifying --> Retrying: admin.listTopics() fails\nBroker not truly reachable
    Verifying --> Connected: admin.listTopics() succeeds\nBroker verified
    Connected --> Disconnected: DISCONNECT event fires
    Disconnected --> Retrying: reconnectKafka called
```

---

### Kafka Dispatcher (`src/dispatchers/dispatcher.js`)

Background worker per environment. Reads from Redis stream and publishes to Kafka in FIFO order.

```mermaid
flowchart TD
    A[Start polling loop] --> B{Redis connected?}
    B -->|NO| C[Sleep pollInterval]
    C --> A
    B -->|YES| D[Update pending count in state]
    D --> E[XRANGE stream — read oldest event]
    E --> F{Any events?}
    F -->|NO| C
    F -->|YES| G[processEvent]

    subgraph processEvent["processEvent — one event at a time"]
        G --> H{Kafka connected?}
        H -->|NO| I[Trigger reconnection\nWait retryInterval\nattempts++]
        I --> J{attempts < maxRetry?}
        J -->|YES| H
        H -->|YES| K[Publish to Kafka]
        K --> L{Publish success?}
        L -->|YES| M[XDEL from stream\nLog success]
        L -->|NO| N[attempts++\nWait retryInterval]
        N --> J
        J -->|NO| O[XADD to DLQ\nXDEL from main stream\nincrementDLQ in state]
    end

    M --> A
    O --> A
```

---

### Fallback Flusher (`src/fallback/flusher.js`)

Background worker that drains file system events into Redis when Redis becomes available.

```mermaid
flowchart TD
    A[Start flush loop] --> B[Update pendingEvents in state]
    B --> C{Redis connected AND file system has events?}
    C -->|NO| D[setFallbackFlushing false\nSleep flushInterval]
    D --> A
    C -->|YES| E[setFallbackFlushing true]
    E --> F[Read oldest file — FIFO]
    F --> G[XADD to dev-stream]
    G --> H[XADD to prod-stream]
    H --> I[Delete file]
    I --> J[Sleep 100ms]
    J --> A
```

---

## 6. Connection State Management

Every connection has three possible states:

| State | Meaning |
|---|---|
| `connected` | Component is up and fully verified |
| `disconnected` | Component was connected but lost connection |
| `retrying` | Component is attempting to reconnect |

### State Transitions

```mermaid
graph LR
    disconnected -->|Attempt starts| retrying
    retrying -->|Success| connected
    retrying -->|Failure| retrying
    connected -->|Connection lost| disconnected
    disconnected -->|Auto retry| retrying
```

### Key Design Rule

> No component polls its own status during a health check.
> State is always pre-maintained in memory.
> Health check just reads it instantly.

---

## 7. Event Lifecycle

```mermaid
journey
    title Event Journey Through Kafka Router
    section Producer Sends Event
      POST /events: 5: Producer
    section Ingress Decision
      Check file system empty: 3: API
      Check Redis state: 3: API
    section Storage
      Write to Redis Streams: 5: API
      OR Write to File System: 3: API
    section Dispatching
      Read from Redis FIFO: 5: Dev Dispatcher, Prod Dispatcher
      Publish to Kafka: 5: Dev Dispatcher, Prod Dispatcher
      Delete from Redis: 5: Dev Dispatcher, Prod Dispatcher
    section On Failure
      Retry n times: 3: Dev Dispatcher, Prod Dispatcher
      Move to DLQ: 1: Dev Dispatcher, Prod Dispatcher
```

---

## 8. Failure Scenarios

### Scenario Matrix

| Scenario | Redis | Dev Kafka | Prod Kafka | Behavior |
|---|---|---|---|---|
| All up | ✅ | ✅ | ✅ | Normal flow — direct to Redis then Kafka |
| Redis down | ❌ | ✅ | ✅ | Events go to file system. Always 200 |
| Redis recovers | ✅ | ✅ | ✅ | Flusher drains file system FIFO into Redis |
| Dev Kafka down | ✅ | ❌ | ✅ | Prod delivers normally. Dev retries then DLQ |
| Prod Kafka down | ✅ | ✅ | ❌ | Dev delivers normally. Prod retries then DLQ |
| Both Kafkas down | ✅ | ❌ | ❌ | Events buffer in Redis. Both retry then DLQ |
| All down | ❌ | ❌ | ❌ | Events go to file system. Always 200 |

---

### Dead Letter Queue

When an event fails to publish to Kafka after `maxRetry` attempts, it is moved to the DLQ for that environment.

DLQ entry structure:

```json
{
  "originalEntryId": "1719600000000-0",
  "event": {
    "eventId": "evt-001",
    "publisherId": "pub-1",
    "eventType": "my-topic",
    "message": "Original event"
  },
  "reason": "Failed after 5 attempts",
  "failedAt": "2026-06-28T12:00:00.000Z"
}
```

| Field | Description |
|---|---|
| `originalEntryId` | Redis stream entry ID for tracing |
| `event` | The original event that failed |
| `reason` | Why it was DLQ'd |
| `failedAt` | Timestamp of DLQ entry |

---

## 9. Fallback System

### Why It Exists

Redis is the primary persistence layer. If Redis is down and we reject events, they are lost forever. The file system fallback ensures:

- Every event is always persisted somewhere
- Application always returns `200`
- No event is ever lost

### How Files Are Named

```text
1719600000123-abc123.json
│              │
│              └── Random suffix (prevents duplicates)
└── Unix timestamp in ms (ensures FIFO when sorted)
```

Sorting files alphabetically gives exact FIFO order.

### FIFO Guarantee During Flush

```mermaid
timeline
    title Event Order Guarantee
    section Redis is DOWN
        Event A : Stored in file system
        Event B : Stored in file system
        Event C : Stored in file system
    section Redis comes back UP
        Event D arrives : Goes to file system (queue not empty)
    section Flusher runs
        Flush A : XADD to Redis streams
        Flush B : XADD to Redis streams
        Flush C : XADD to Redis streams
        Flush D : XADD to Redis streams
    section Result in Redis
        Order preserved : A then B then C then D
```

### Routing Decision Logic

```mermaid
flowchart TD
    A[Event arrives] --> B{File system\nhas events?}
    B -->|YES — preserve order| C[Write to file system]
    B -->|NO| D{Redis\nconnected?}
    D -->|NO| C
    D -->|YES| E[Write to Redis streams]
    E --> F{Write\nsucceeded?}
    F -->|NO — unexpected error| C
    F -->|YES| G[Return 200 storage redis]
    C --> H[Return 200 storage fallback]
```

---

## 10. API Reference

### POST /events

Accepts an incoming event and routes it to both Dev and Prod environments.

**Request:**

```http
POST /events
Content-Type: application/json
```

```json
{
  "eventId": "evt-001",
  "publisherId": "my-service",
  "eventType": "my-kafka-topic",
  "message": "Any data you want to send"
}
```

| Field | Type | Required | Description |
|---|---|---|---|
| `eventId` | string | Yes | Unique identifier for this event |
| `publisherId` | string | Yes | Identifier of the sending service |
| `eventType` | string | Yes | Kafka topic name to publish to |
| `message` | string | Yes | Event payload |

**Response — Stored in Redis:**

```json
{
  "success": true,
  "message": "Event routed to both streams.",
  "eventId": "evt-001",
  "storage": "redis",
  "streamEntryIds": {
    "dev": "1719600000000-0",
    "prod": "1719600000000-0"
  }
}
```

**Response — Stored in Fallback:**

```json
{
  "success": true,
  "message": "Event stored in fallback queue. Redis is currently unavailable.",
  "storage": "fallback"
}
```

**Response — Validation Error:**

```json
{
  "success": false,
  "message": "Event body cannot be empty."
}
```

| HTTP Status | Meaning |
|---|---|
| `200` | Event accepted and persisted |
| `400` | Request body is empty or invalid |

---

### GET /health

Returns the real time state of all system components.

**Request:**

```http
GET /health
```

**Response — Healthy:**

```json
{
  "status": "healthy",
  "uptime": 3600.5,
  "timestamp": "2026-06-28T12:00:00.000Z",
  "connections": {
    "redis": {
      "status": "connected",
      "lastConnectedAt": "2026-06-28T11:00:00.000Z",
      "lastDisconnectedAt": null,
      "retryCount": 0
    },
    "kafka": {
      "dev": {
        "status": "connected",
        "lastConnectedAt": "2026-06-28T11:00:01.000Z",
        "lastDisconnectedAt": null,
        "retryCount": 0
      },
      "prod": {
        "status": "connected",
        "lastConnectedAt": "2026-06-28T11:00:02.000Z",
        "lastDisconnectedAt": null,
        "retryCount": 0
      }
    }
  },
  "streams": {
    "dev": {
      "pending": 0,
      "dlqCount": 0
    },
    "prod": {
      "pending": 0,
      "dlqCount": 0
    }
  },
  "fallback": {
    "pendingEvents": 0,
    "isFlushing": false
  }
}
```

**Response — Degraded:**

```json
{
  "status": "degraded",
  "uptime": 120.3,
  "timestamp": "2026-06-28T12:00:00.000Z",
  "connections": {
    "redis": {
      "status": "retrying",
      "lastConnectedAt": null,
      "lastDisconnectedAt": "2026-06-28T12:00:00.000Z",
      "retryCount": 4
    },
    "kafka": {
      "dev": { "status": "connected", ... },
      "prod": { "status": "connected", ... }
    }
  },
  "streams": { ... },
  "fallback": {
    "pendingEvents": 3,
    "isFlushing": false
  }
}
```

| HTTP Status | Meaning |
|---|---|
| `200` | All components healthy |
| `503` | One or more components are down |

---

## 11. Configuration Reference

All configuration is managed through the `.env` file.

| Variable | Default | Description |
|---|---|---|
| `PORT` | `3000` | HTTP server port |
| `REDIS_HOST` | `127.0.0.1` | Redis server hostname |
| `REDIS_PORT` | `6379` | Redis server port |
| `REDIS_PASSWORD` | `null` | Redis authentication password |
| `REDIS_RETRY_INTERVAL_MS` | `5000` | Milliseconds between Redis retry attempts |
| `KAFKA_DEV_BROKER` | `localhost:9092` | Dev Kafka broker address |
| `KAFKA_PROD_BROKER` | `localhost:9094` | Prod Kafka broker address |
| `KAFKA_MAX_RETRY` | `5` | Max publish attempts before DLQ |
| `REDIS_DEV_STREAM` | `dev-stream` | Redis stream name for Dev |
| `REDIS_PROD_STREAM` | `prod-stream` | Redis stream name for Prod |
| `REDIS_DEV_DLQ` | `dev-dlq` | Redis stream name for Dev DLQ |
| `REDIS_PROD_DLQ` | `prod-dlq` | Redis stream name for Prod DLQ |
| `FALLBACK_DIR` | `./data` | Directory for file system fallback events |

---

## 12. Project Structure

```text
kafka-router/
│
├── src/
│   │
│   ├── config/
│   │   └── index.js          # All config loaded from .env
│   │
│   ├── state/
│   │   └── index.js          # Central state object and update functions
│   │
│   ├── connections/
│   │   ├── redis.js           # Redis connection lifecycle manager
│   │   └── kafka.js           # Kafka connection lifecycle manager (dev + prod)
│   │
│   ├── streams/
│   │   └── index.js          # Redis stream read/write/delete/DLQ helpers
│   │
│   ├── dispatchers/
│   │   └── dispatcher.js     # Reusable Kafka dispatcher factory
│   │
│   ├── fallback/
│   │   ├── fileStore.js      # File system read/write/delete helpers
│   │   └── flusher.js        # Background worker to flush files into Redis
│   │
│   └── routes/
│       ├── ingressRoute.js   # POST /events — accepts and routes events
│       └── healthRoute.js    # GET /health — returns system state
│
├── data/                     # Fallback event files (auto created)
│   └── *.json
│
├── index.js                  # App entry point
├── .env                      # Environment configuration
├── .env.example              # Configuration template
└── package.json
```

---

## 13. How To Run

### Prerequisites

| Requirement | Version |
|---|---|
| Node.js | 18 or higher |
| Redis | Any recent version |
| Kafka | Two brokers (Dev and Prod) |
| Docker | For running Redis and Kafka locally |
| Docker Compose | Latest (included with Docker Desktop) | Orchestrates all infrastructure containers |

---

### Installation

```bash
git clone <repository-url>
cd kafka-router
npm install
```

---

### Environment Setup

```bash
cp .env.example .env
```

Edit `.env` with your values:

```env
PORT=3000

REDIS_HOST=127.0.0.1
REDIS_PORT=6379
REDIS_PASSWORD=your_redis_password
REDIS_RETRY_INTERVAL_MS=5000

KAFKA_DEV_BROKER=localhost:9092
KAFKA_PROD_BROKER=localhost:9094
KAFKA_MAX_RETRY=5

REDIS_DEV_STREAM=dev-stream
REDIS_PROD_STREAM=prod-stream
REDIS_DEV_DLQ=dev-dlq
REDIS_PROD_DLQ=prod-dlq

FALLBACK_DIR=./data
```

### Start Infrastructure Containers

The project includes a `docker-compose.yml` that spins up everything you need:

| Container | Purpose | External Port |
|---|---|---|
| `kafka-dev` | Dev Kafka broker | `9093` |
| `kafka-prod` | Prod Kafka broker | `9095` |
| `redis` | Redis with persistence | `6379` |
| `kafka-ui` | Kafka management dashboard | `8080` |

Start all containers:

```bash
docker compose up -d
```

Verify all containers are running:

```bash
docker compose ps
```

Expected output:

```text
NAME              STATUS
kafka-dev         running
kafka-prod        running
redis_container   running
kafka-ui          running
```

Wait about 10–15 seconds for Kafka brokers to fully initialize before starting the application.

---

### Start The Application

```bash
node index.js
```

Expected startup output:

```text
[Redis] Connected and ready
[Kafka-dev] Attempting to connect...
[Kafka-prod] Attempting to connect...
[Dispatcher-dev] Started. Polling every 2000ms
[Dispatcher-prod] Started. Polling every 2000ms
[Flusher] Started. Checking every 3000ms
Kafka Router running on port 3000
[Kafka-dev] Broker verified and reachable
[Kafka-prod] Broker verified and reachable
```

---

### Verify Everything Is Running

```bash
curl http://localhost:3000/health
```

All statuses should show `connected` and overall status should be `healthy`.

---

### Send Your First Event

```bash
curl -X POST http://localhost:3000/events \
  -H "Content-Type: application/json" \
  -d '{
    "eventId": "evt-001",
    "publisherId": "my-service",
    "eventType": "my-topic",
    "message": "Hello Kafka Router"
  }'
```

---

### Monitor Redis Streams

```bash
redis-cli
AUTH your_password

# Check stream lengths
XLEN dev-stream
XLEN prod-stream
XLEN dev-dlq
XLEN prod-dlq

# Read events in streams
XRANGE dev-stream - +
XRANGE prod-stream - +

# Read DLQ events
XRANGE dev-dlq - +
XRANGE prod-dlq - +
```

---