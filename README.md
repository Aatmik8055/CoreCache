# CoreCache - High-Performance Multithreaded Caching HTTP Proxy Server

CoreCache is a lightweight, high-performance, multithreaded HTTP/HTTPS Caching Forward Proxy Server written in Core Java (JDK 17+ / JDK 21). It features thread-safe in-memory HTTP response caching with LRU capacity & memory-budget eviction and TTL expiration, HTTPS `CONNECT` tunneling, transparent non-`GET` pass-through, SSRF guardrails, `X-Cache` diagnostics, and an automated benchmark & verification suite.

---

## 🚀 Key Features

* **High-Throughput Concurrency**: Master-worker TCP socket server (backlog `1024`) backed by a fixed-size `ExecutorService` thread pool plus a daemon relay pool for `CONNECT` tunnels.
* **Thread-Safe Memory-Bounded LRU Cache**: Access-ordered `LinkedHashMap` guarded by a `ReentrantReadWriteLock`, enforcing both item capacity (`maxCapacity`) and byte budget (`maxMemoryBytes`, default 50 MB).
  * **Exclusive Write Locks on Reads & Writes**: Both `get()` and `put()` acquire the write lock so access-order LRU updates and evictions remain thread-safe without data races; `size()` and `getCurrentMemoryBytes()` use the read lock.
* **TTL Expiration & LRU Eviction**: Automatically invalidates expired cached payloads and evicts Least Recently Used items upon reaching capacity or memory limits.
* **HTTPS `CONNECT` Tunneling**: Intercepts `CONNECT host:port`, establishes a direct upstream TCP socket, responds with `200 Connection Established`, and relays bi-directional encrypted TLS bytes.
* **Non-`GET` Pass-Through & `X-Cache` Diagnostics**: Transparently forwards `POST`, `PUT`, `DELETE`, `HEAD`, `OPTIONS`, and `PATCH` requests (including `Content-Length` bodies) without caching, and tags responses with `X-Cache: HIT`, `MISS`, or `BYPASS`.
* **HTTP Cache Semantics & SSRF Guardrails**: Caches only `2xx` responses, honors `Cache-Control` (`no-store`, `no-cache`, `private`, `max-age`), resolves origin-form `GET` requests via `Host`, and blocks link-local/cloud metadata targets (`169.254.x.x`, `metadata.google.internal`, `instance-data`) with `403 Forbidden`.
* **Standard Library Only**: Zero external runtime dependencies. Built entirely using standard Java network and concurrency packages (`java.net`, `java.util.concurrent`).
* **Automated Benchmark & Verification Suite**: Embedded test runner verifying TTL/LRU & memory-bounded eviction, concurrent cache safety, HTTP/HTTPS proxy semantics, percentile hit latencies (`p50`/`p90`/`p99`), and concurrent load throughput.

---

## 🏗️ Architecture & Data Flow

```mermaid
sequenceDiagram
    autonumber
    actor Client as Client Application
    participant Server as ProxyServer (ExecutorService)
    participant Worker as ClientHandler (Runnable)
    participant Cache as HttpCache (LinkedHashMap + ReentrantReadWriteLock)
    participant Target as Upstream Web Server

    Client->>Server: TCP Connection (Port 7001)
    Server->>Worker: Dispatch client socket to fixed thread pool
    Worker->>Worker: Parse Request Line, Headers, SSRF Check
    alt SSRF Blocked Target
        Worker->>Client: HTTP/1.1 403 Forbidden
    else HTTPS CONNECT Tunnel
        Worker->>Target: Open raw TCP socket (port 443)
        Worker->>Client: HTTP/1.1 200 Connection Established
        Worker<<-->>Target: Bi-directional raw byte relay
    else Non-GET Request (POST/PUT/DELETE/HEAD)
        Worker->>Target: Forward request & body via HttpURLConnection
        Target-->>Worker: HTTP Response
        Worker->>Client: HTTP Response + X-Cache: BYPASS
    else HTTP GET Request
        alt Cache Lookup Allowed
            Worker->>Cache: get(targetUrl)
        end
        alt Cache Hit (Valid & Non-Expired)
            Cache-->>Worker: Return byte[] payload (hitCounter++)
            Worker->>Client: Cached HTTP Response + X-Cache: HIT
        else Cache Miss / Bypass
            Cache-->>Worker: Return null (missCounter++)
            Worker->>Target: Forward GET via HttpURLConnection (Proxy.NO_PROXY)
            Target-->>Worker: HTTP Response + Raw Byte Stream
            opt Cacheable (2xx & Cache-Control permits)
                Worker->>Cache: put(targetUrl, payload) [LRU & Memory Eviction]
            end
            Worker->>Client: HTTP Response + X-Cache: MISS / BYPASS
        end
    end
    Worker->>Client: Close Socket (try-with-resources)
```

---

## 📂 Project Directory Structure

```text
CoreCache-HTTP-Proxy/
├── src/
│   ├── main/
│   │   └── java/com/corecache/proxy/
│   │       ├── cache/
│   │       │   └── HttpCache.java         # Thread-safe memory-bounded LRU cache with TTL
│   │       ├── handler/
│   │       │   └── ClientHandler.java     # HTTP caching, CONNECT tunneling, pass-through, SSRF guard
│   │       └── server/
│   │           └── ProxyServer.java       # Master TCP socket server & thread pool executors
│   └── test/
│       └── java/com/corecache/proxy/
│           ├── HttpCacheTest.java               # Unit tests (TTL, LRU, memory bounds, concurrency)
│           ├── ProxyServerIntegrationTest.java  # E2E tests (GET/POST/PUT/DELETE/HEAD, CONNECT, SSRF)
│           └── BenchmarkRunner.java             # Full suite + JIT-warmed percentile & stress benchmark
├── target/                                # Compiled Java bytecode (classes/ & test-classes/)
├── .dockerignore                          # Docker build context exclusions
├── .gitignore                             # Version control ignore rules
├── Dockerfile                             # Multi-stage JDK 21 builder & JRE 21 Alpine runtime
├── LICENSE                                # Open-source license
├── README.md                              # Project documentation
├── docker-compose.yml                     # Container service definition (Port 7001)
└── pom.xml                                # Standard Maven build descriptor (zero dependencies)
```

---

## ⚡ Quickstart & How to Run

### Prerequisites
* JDK 17 or JDK 21 installed (`java -version` and `javac -version`).

### 1. Clone the Repository
```bash
git clone https://github.com/your-username/CoreCache-HTTP-Proxy.git
cd CoreCache-HTTP-Proxy
```

### 2. Compile the Source Code
**Linux / macOS:**
```bash
javac -d target/classes $(find src/main/java -name "*.java")
javac -cp target/classes -d target/test-classes $(find src/test/java -name "*.java")
```

**Windows (PowerShell):**
```powershell
javac -d target/classes src/main/java/com/corecache/proxy/cache/*.java src/main/java/com/corecache/proxy/handler/*.java src/main/java/com/corecache/proxy/server/*.java
javac -cp target/classes -d target/test-classes src/test/java/com/corecache/proxy/*.java
```

### 3. Run the Unit, Integration & Benchmark Suites
`BenchmarkRunner` executes all unit tests (`HttpCacheTest`), integration tests (`ProxyServerIntegrationTest`), and the JIT-warmed latency & burst stress benchmark:
```bash
# Run everything (6 unit tests + 10 integration tests + 1,201-request benchmark)
java -cp "target/classes;target/test-classes" com.corecache.proxy.BenchmarkRunner

# Or run individual test suites
java -cp "target/classes;target/test-classes" com.corecache.proxy.HttpCacheTest
java -cp "target/classes;target/test-classes" com.corecache.proxy.ProxyServerIntegrationTest
```
*(On Linux/macOS, use `:` instead of `;` in `-cp`, e.g., `target/classes:target/test-classes`.)*

### 4. Run the Standalone Proxy Server
Start the proxy server on port **`7001`** (or pass a custom port as a command line argument):
```bash
java -cp target/classes com.corecache.proxy.server.ProxyServer 7001
```

Or build an executable JAR with Maven (optional):
```bash
mvn package
java -jar target/corecache-http-proxy-1.0.0.jar 7001
```

### 5. Run with Docker / Docker Compose
Build and start the containerized proxy on port **`7001`**:
```bash
docker compose up --build
```

Or build and run directly with Docker:
```bash
docker build -t corecache-http-proxy .
docker run -p 7001:7001 --rm corecache-http-proxy
```

### 6. Test Proxying HTTP & HTTPS Requests
In a separate terminal, test caching, HTTPS tunneling, and non-`GET` pass-through:
```bash
# Cached HTTP GET (1st request: X-Cache: MISS, 2nd request: X-Cache: HIT)
curl -i -x http://localhost:7001 http://httpbin.org/get

# HTTPS CONNECT Tunneling
curl -i -x http://localhost:7001 https://httpbin.org/get

# Non-GET Pass-Through (X-Cache: BYPASS)
curl -i -x http://localhost:7001 -X POST http://httpbin.org/post -d "hello=world"
```

---

## 📊 Benchmark Metrics Overview

| Metric | Measured Result | Description |
| :--- | :--- | :--- |
| **Total Requests Executed** | `1,201` | 1 Cold Miss + 200 JIT Warmup + 500 Latency Samples + 500 Burst |
| **Burst Concurrency Level** | `50 Threads` | Concurrent client worker threads issuing burst load |
| **Cold Cache Miss Latency** | `64.28 ms` | Initial fetch + simulated 50 ms upstream delay |
| **Warm Cache Hit (Avg / p50)** | **`0.718 ms / 0.690 ms`** | **`93.2x` speedup** over cold miss via in-memory lookup |
| **Warm Cache Hit (p90 / p95 / p99)** | **`0.933 ms / 1.031 ms / 1.697 ms`** | Sub-1.7ms p99 tail latency after JIT warmup |
| **Burst Reliability** | **`500 / 500 (100.0%)`** | Zero dropped or failed requests in `171.40 ms` |
| **Measured Throughput** | **`2,917.14 req/sec`** | Concurrent execution over local loopback |
| **Cache Hit Ratio** | **`99.92%`** | 1,200 Hits / 1 Miss |

---

## ⚙️ Configuration & Customization

* **Port Number**: Pass the port number as a command-line argument when starting `ProxyServer` (default is `7001`):
  ```bash
  java -cp target/classes com.corecache.proxy.server.ProxyServer <PORT>
  ```
* **Thread Pool Size**: Configured via `INITIAL_THREAD_POOL_SIZE` in [`ProxyServer.java`](src/main/java/com/corecache/proxy/server/ProxyServer.java) (default: `16`).
* **Cache Capacity, TTL & Memory Limit**: Default capacity (`100` items), TTL (`60,000 ms`), and memory limit (`50 MB`) can be adjusted via `HttpCache(maxCapacity, defaultTtlMs, maxMemoryBytes)` in [`HttpCache.java`](src/main/java/com/corecache/proxy/cache/HttpCache.java).

---

## 📜 License

This project is licensed under the MIT License. See [`LICENSE`](LICENSE) for details.
