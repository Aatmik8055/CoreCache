# CoreCache - High-Performance Multithreaded Caching HTTP Proxy Server

CoreCache is a lightweight, high-performance, multithreaded HTTP Proxy Server written in Core Java (JDK 17+ / JDK 21). It features thread-safe in-memory HTTP response caching with LRU capacity eviction and TTL expiration, fixed thread pool concurrency management, and an automated benchmark testing suite.

---

## 🚀 Key Features

* **High-Throughput Concurrency**: Master-worker TCP socket server backed by a fixed-size `ExecutorService` thread pool to prevent thread explosion under burst traffic.
* **Thread-Safe In-Memory LRU Cache**: Access-ordered `LinkedHashMap` guarded by a fine-grained `ReentrantReadWriteLock`.
  * **Read Locks**: Multiple concurrent readers serve cache hits simultaneously without blocking.
  * **Write Locks**: Eviction and structural mutations acquire exclusive write locks.
* **TTL Expiration & LRU Eviction**: Automatically invalidates expired cached payloads and evicts Least Recently Used items upon reaching capacity limits.
* **Standard Library Only**: Zero external runtime dependencies. Built entirely using standard Java network and concurrency packages (`java.net`, `java.util.concurrent`).
* **Automated Benchmark & Verification Suite**: Embedded test runner evaluating cache hit latency, TTL/LRU eviction policies, and concurrent load throughput.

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
    Worker->>Worker: Read & Parse HTTP Request (GET)
    Worker->>Cache: get(targetUrl)
    
    alt Cache Hit (Valid & Non-Expired)
        Cache-->>Worker: Return byte[] payload (hitCounter++)
        Worker->>Client: HTTP/1.1 200 OK + Cached Payload
    else Cache Miss (or Expired Entry)
        Cache-->>Worker: Return null (missCounter++)
        Worker->>Target: Forward GET request via direct TCP socket
        Target-->>Worker: HTTP Response + Raw Byte Stream
        Worker->>Cache: put(targetUrl, payload) [LRU Eviction if full]
        Worker->>Client: Send HTTP Response + Raw Bytes
    end
    Worker->>Client: Close Socket (try-with-resources)
```

---

## 📂 Project Directory Structure

```text
CoreCache-HTTP-Proxy/
├── src/
│   ├── ProxyServer.java       # Master TCP socket server & thread pool executor
│   ├── ClientHandler.java     # Connection worker handling HTTP parsing & upstream calls
│   ├── HttpCache.java         # Thread-safe LRU cache with TTL & ReadWriteLock
│   └── BenchmarkRunner.java   # Automated unit test & performance benchmark runner
├── bin/                       # Compiled Java bytecode (.class files)
├── .gitignore                 # Version control ignore rules
├── LICENSE                    # Open-source license
└── README.md                  # Project documentation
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
```bash
javac -d bin src/*.java
```

### 3. Run the Automated Benchmark Suite
Runs unit tests for TTL expiration & LRU capacity eviction followed by a high-concurrency throughput test:
```bash
java -cp bin BenchmarkRunner
```

### 4. Run the Standalone Proxy Server
Start the proxy server on port **`7001`** (or pass a custom port as a command line argument):
```bash
java -cp bin ProxyServer 7001
```

### 5. Test Proxying HTTP Requests
In a separate terminal, route HTTP GET requests through the proxy:
```bash
curl -x http://localhost:7001 http://httpbin.org/get
```

---

## 📊 Benchmark Metrics Overview

| Metric | Typical Result | Description |
| :--- | :--- | :--- |
| **Concurrency Level** | `20 Threads` | Concurrent worker threads issuing requests |
| **Cache Miss Latency** | `~300 - 450 ms` | Initial fetch + upstream network connection |
| **Cache Hit Latency** | **`< 5 ms`** | **~60x+ latency reduction** via in-memory lookup |
| **Throughput** | **`> 600 req/sec`** | Concurrent execution over local proxy loopback |

---

## ⚙️ Configuration & Customization

* **Port Number**: Pass the port number as a command-line argument when starting `ProxyServer` (default is `7001`):
  ```bash
  java -cp bin ProxyServer <PORT>
  ```
* **Thread Pool Size**: Configured via `INITIAL_THREAD_POOL_SIZE` in [`ProxyServer.java`](src/ProxyServer.java) (default: `16`).
* **Cache Capacity & TTL**: Default capacity (100 items) and TTL (60,000 ms) can be adjusted when instantiating `HttpCache` in [`HttpCache.java`](src/HttpCache.java).

---

## 📜 License

This project is licensed under the MIT License. See [`LICENSE`](LICENSE) for details.
