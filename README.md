<p align="center">
  <img src="assets/banner.svg" alt="webtransport4j" width="100%" />
</p>

<h1 align="center">
  webtransport<span style="color:#7C3AED;">4j</span>
</h1>

<p align="center">
  <strong>WebTransport over HTTP/3 for Java, built on Netty and QUIC.</strong>
</p>

<p align="center">
  Bidirectional streams · Unidirectional streams · Datagrams · RFC 9218 Priority · Reactive Streams
</p>

<p align="center">
  <a href="https://datatracker.ietf.org/doc/draft-ietf-webtrans-http3/">
    <img src="https://img.shields.io/badge/WebTransport-HTTP%2F3-0969da?style=flat-square" alt="WebTransport over HTTP/3">
  </a>
  <a href="https://netty.io/">
    <img src="https://img.shields.io/badge/Powered%20by-Netty-5b5fc7?style=flat-square" alt="Powered by Netty">
  </a>
  <img src="https://img.shields.io/badge/Java-8%2B-e76f00?style=flat-square&logo=openjdk&logoColor=white" alt="Java 8+">
  <img src="https://img.shields.io/badge/status-pre--1.0-f0ad4e?style=flat-square" alt="Pre-1.0">
  <a href="LICENSE">
    <img src="https://img.shields.io/badge/license-Apache%202.0-2ea44f?style=flat-square" alt="Apache License 2.0">
  </a>
  <a href="https://deepwiki.com/webtransport4j/webtransport4j">
  <img src="https://img.shields.io/badge/Ask-DeepWiki-blue" alt="Ask DeepWiki">
  

</a>
  <a href="https://www.bestpractices.dev/projects/15763"><img src="https://www.bestpractices.dev/projects/15763/badge"></a>
  <img alt="CodeRabbit Pull Request Reviews" src="https://img.shields.io/coderabbit/prs/github/webtransport4j/webtransport4j">
  <a href="https://github.com/webtransport4j/webtransport4j/actions">
  <img src="https://github.com/webtransport4j/webtransport4j/actions/workflows/ci.yml/badge.svg?branch=main" alt="Build Status">
</a>
</p>

<p align="center">
  <a href="#quick-start">Quick Start</a>
  ·
  <a href="API_GUIDE.md">API Guide</a>
  ·
  <a href="RUNBOOK.md">SRE Runbook</a>
  ·
  <a href="CAPACITY_PLANNING.md">Capacity Planning</a>
  ·
  <a href="#architecture">Architecture</a>
  ·
  <a href="#interoperability">Interoperability</a>
  ·
  <a href="#benchmarking">Benchmarks</a>
  ·
  <a href="#project-status">Project Status</a>
</p>

## Sponsors

<p align="left">
  <kbd>
    <a href="https://stau.ai">
      <img src="assets/stau-ai.png" alt="Sponsored by STAU.AI" height="45">
    </a>
  </kbd>
</p>

<p align="left">
  <sub>Sponsored by <a href="https://stau.ai"><strong>STAU.AI</strong></a></sub>
</p>

---
### AI Usage Disclosure

The core architecture and initial implementation of **webtransport4j** were designed and developed by a human expert. AI-assisted development was subsequently used to refine, extend, and improve the implementation.

Implementation correctness and protocol compliance are assessed through automated tests and interoperability testing against independent client implementations, rather than relying on AI-generated assurances.

AI is used as a development accelerator, not as a source of truth for protocol correctness.

---
**webtransport4j** is a WebTransport server implementation for the JVM.

It exposes WebTransport sessions, QUIC streams, and datagrams through a Java API while using **Netty HTTP/3 and QUIC** for the underlying transport.

WebTransport is useful when a single ordered TCP stream is not enough: applications can use multiple independent reliable streams alongside unreliable datagrams, all within the same secure HTTP/3 connection.

```text
WebTransport API
      │
      ├── Bidirectional Streams
      ├── Unidirectional Streams
      └── Datagrams
      │
    HTTP/3
      │
     QUIC
      │
   TLS 1.3
      │
     UDP
```

## At a glance

|                           |                                                            |
| ------------------------- | ---------------------------------------------------------- |
| **Protocol**              | WebTransport over HTTP/3                                   |
| **Network stack**         | Netty HTTP/3 + QUIC                                        |
| **Reliable transport**    | Bidirectional and unidirectional QUIC streams              |
| **Unreliable transport**  | QUIC datagrams                                             |
| **Programming model**     | Callbacks, `CompletableFuture`, Reactive Streams           |
| **Routing**               | Path-based WebTransport endpoints                          |
| **Native transports**     | `epoll`, `io_uring`, `kqueue`, NIO                         |
| **Framework integration** | Standalone Java, Spring Boot, Quarkus integration patterns |
| **License**               | Apache License 2.0                                         |

---

## Why WebTransport?

WebSocket gives an application one reliable and ordered data channel.

WebTransport exposes QUIC more directly. A single session can contain independent streams and unreliable datagrams, allowing an application to choose the appropriate delivery semantics for each type of traffic.

|                              |     WebSocket     |   WebTransport   |
| ---------------------------- | :---------------: | :--------------: |
| Transport                    |        TCP        |       QUIC       |
| Reliable ordered data        |         ✓         |         ✓        |
| Multiple independent streams |         —         |         ✓        |
| Unidirectional streams       |         —         |         ✓        |
| Unreliable datagrams         |         —         |         ✓        |
| Stream-level loss isolation  |         —         |         ✓        |
| Multiplexing                 | Application-level |  Transport-level |
| Encryption                   |        TLS        | TLS 1.3 via QUIC |

For applications carrying different classes of real-time traffic, that distinction matters.

A slow or loss-affected reliable stream does not have to stop unrelated QUIC streams, while latency-sensitive data can be sent as datagrams without retransmission.

---

## Architecture

```mermaid
flowchart TB
    Client["Browser / Native WebTransport Client"]

    Client -->|"HTTP/3 WebTransport session"| Server

    subgraph Server["webtransport4j"]
        Router["Path Router"]
        Handler["WebTransportHandler"]
        Session["WebTransportSession"]

        Router --> Handler
        Handler --> Session

        Session --> Bidi["Bidirectional Streams"]
        Session --> Uni["Unidirectional Streams"]
        Session --> DG["Datagrams"]
    end

    Server --> H3["Netty HTTP/3"]
    H3 --> QUIC["Netty QUIC + TLS 1.3"]
    QUIC --> Native["epoll · io_uring · kqueue · NIO"]
    Native --> UDP["UDP"]
```

The application works with WebTransport concepts rather than HTTP/3 framing directly.

`WebTransportSession` represents a session. Each session can receive or create streams and exchange datagrams independently.

By default, each `WebTransportServer` instance binds a single UDP socket (`socketCount = 1`), with Netty's QUIC codec reading, decrypting, and demultiplexes inbound packets on that channel's single event loop. To scale beyond single-core UDP throughput on the same port, configure `.socketCount(N)` on `WebTransportServerBuilder` or set `webtransport4j.server.socket.count=0` (auto-detects CPU cores) to shard packet I/O across $N$ sockets via `SO_REUSEPORT` and Netty's `QuicCodecDispatcher`, as described in [CAPACITY_PLANNING.md](CAPACITY_PLANNING.md).

---

## Core capabilities

<table>
<tr>
<td width="33%" valign="top">

### Multiplexed streams

Create independent bidirectional and unidirectional streams within the same WebTransport session.

</td>
<td width="33%" valign="top">

### Datagrams

Send messages where low latency is more important than reliable retransmission or ordering.

</td>
<td width="33%" valign="top">

### Asynchronous API

Operations such as stream creation and writes integrate with Java's `CompletableFuture`.

</td>
</tr>

<tr>
<td width="33%" valign="top">

### Path routing

Host multiple WebTransport application endpoints on the same server.

</td>
<td width="33%" valign="top">

### Native transports

Use Netty's `epoll`, `io_uring`, or `kqueue` transports where available, with NIO fallback.

</td>
<td width="33%" valign="top">

### Framework integration

Use webtransport4j directly or integrate it with Spring Boot and reactive application stacks.

</td>
</tr>
</table>

---

## Quick start

### 1. Build

webtransport4j is currently pre-1.0 and does not yet have a stable published release.

Clone and install the current development version:

```bash
git clone https://github.com/webtransport4j/webtransport4j.git
cd webtransport4j

mvn clean install
```

Current coordinates:

```xml
<dependency>
    <groupId>io.github.webtransport4j</groupId>
    <artifactId>webtransport4j</artifactId>
    <version>0.1.0</version>
</dependency>
```

> [!NOTE]
> **Build Requirements**: Compiling and testing the repository from source requires **JDK 17+** (JDK 25 recommended for full multi-release packaging).
> **Runtime Compatibility**: The published JAR is fully compatible with **Java 8+** (including LTS 11, 17, 21, and 25+). See the [Java Compatibility Matrix](#java-compatibility-matrix) for details.

### 2. Start a server

```java
import io.github.webtransport4j.api.WebTransportBuffer;
import io.github.webtransport4j.api.WebTransportHandler;
import io.github.webtransport4j.api.WebTransportSession;
import io.github.webtransport4j.api.WebTransportStream;
import io.github.webtransport4j.server.WebTransportServer;

public final class EchoServer {

    public static void main(String[] args) throws Exception {

        WebTransportServer server = WebTransportServer.builder()
            .port(4433)
            .ssl("localhost-key.pem", "localhost.pem")
            .allowedOrigins("https://localhost:8443")
            .handler("/echo", new WebTransportHandler() {

                @Override
                public void onSessionReady(WebTransportSession session) {
                    System.out.println(
                        "Session established: " +
                        session.getSessionStreamId()
                    );
                }

                @Override
                public void onIncomingStream(
                    WebTransportSession session,
                    WebTransportStream stream) {

                    stream.onData(buffer -> {
                        byte[] data = buffer.readBytes();

                        if (stream.isBidirectional()) {
                            stream.write(data);
                        }
                    });
                }

                @Override
                public void onDatagramReceived(
                    WebTransportSession session,
                    WebTransportBuffer buffer) {

                    byte[] data = buffer.readBytes();
                    session.sendDatagram(data);
                }
            })
            .build();

        server.startAndAwait();
    }
}
```

### 3. Connect from a browser

```javascript
const transport =
    new WebTransport("https://localhost:4433/echo");

await transport.ready;

console.log("connected");
```

Create a bidirectional stream:

```javascript
const stream =
    await transport.createBidirectionalStream();

const writer = stream.writable.getWriter();
const reader = stream.readable.getReader();

await writer.write(
    new TextEncoder().encode("hello")
);

const { value } = await reader.read();

console.log(
    new TextDecoder().decode(value)
);
```

Send a datagram:

```javascript
const writer =
    transport.datagrams.writable.getWriter();

await writer.write(
    new TextEncoder().encode("position:42,17")
);
```

---

## Programming model

### Sessions

A `WebTransportSession` represents an established WebTransport session.

```java
session.createBiStream();
session.createUniStream();
session.sendDatagram(data);
```

A single session can contain multiple independent streams.

```mermaid
flowchart LR
    Session["WebTransportSession"]

    Session --> B1["Bidi Stream #1"]
    Session --> B2["Bidi Stream #2"]
    Session --> U1["Uni Stream #1"]
    Session --> U2["Uni Stream #2"]
    Session --> D["Datagrams"]
```

### Asynchronous operations

Public asynchronous operations integrate with `CompletableFuture`.

```java
session.createBiStream()
    .thenCompose(stream ->
        stream.writeText("hello from server"))
    .exceptionally(cause -> {
        cause.printStackTrace();
        return null;
    });
```

No framework-specific future type is required by the core API.

### Incoming streams

```java
@Override
public void onIncomingStream(
    WebTransportSession session,
    WebTransportStream stream) {

    stream.onData(buffer -> {
        System.out.println(
            "received " +
            buffer.readableBytes() +
            " bytes"
        );
    });
}
```

### Datagrams

```java
@Override
public void onDatagramReceived(
    WebTransportSession session,
    WebTransportBuffer data) {

    System.out.println(
        "datagram: " +
        data.readableBytes() +
        " bytes"
    );
}
```

---

## Path-based endpoints

Different application protocols can be exposed through different paths.

```java
WebTransportServer server =
    WebTransportServer.builder()
        .port(4433)
        .ssl("server-key.pem", "server-cert.pem")
        .handler("/chat", chatHandler)
        .handler("/telemetry", telemetryHandler)
        .handler("/events", eventHandler)
        .build();
```

```text
https://example.com/chat
                    └── ChatHandler

https://example.com/telemetry
                    └── TelemetryHandler

https://example.com/events
                    └── EventsHandler
```

A default handler can also be registered for unmatched routes:

```java
.defaultHandler(defaultHandler)
```

---

## Server configuration

The server builder exposes the primary transport and resource controls:

```java
WebTransportServer server =
    WebTransportServer.builder()
        .host("0.0.0.0")
        .port(4433)
        .ssl(
            "server-key.pem",
            "server-cert.pem"
        )
        .allowedOrigins(
            "https://example.com"
        )
        .transportType("auto")
        .idleTimeout(
            60,
            TimeUnit.SECONDS
        )
        .maxStreams(
            500,
            500
        )
        .maxData(
            16 * 1024 * 1024
        )
        .handler(
            "/transport",
            handler
        )
        .build();
```

### Transport selection

```text
              auto
                │
        ┌───────┼────────┐
        │       │        │
      Linux   macOS    Fallback
        │       │        │
   epoll /   kqueue     NIO
   io_uring
```

Supported transport values:

| Value     | Transport                                   |
| --------- | ------------------------------------------- |
| `auto`    | Automatically select an available transport |
| `epoll`   | Linux native epoll                          |
| `iouring` | Linux native io_uring                       |
| `kqueue`  | macOS/BSD native kqueue                     |
| `nio`     | Java NIO                                    |

> **Note:** On Linux where both `epoll` and `io_uring` are available, `auto` picks `epoll` first. Epoll supports both UDP GRO (Generic Receive Offload) and GSO (Generic Segmentation Offload) in Netty, enabling maximum bidirectional throughput (~600 MB/s) out of the box. While `io_uring` supports UDP GSO, Netty's `io_uring` datagram channel currently lacks UDP GRO packet slicing on receive. To explicitly benchmark or use `io_uring`, set `webtransport4j.server.transport=iouring`. See the `webtransport4j.server.transport` comment in `webtransport.properties` and [CAPACITY_PLANNING.md](CAPACITY_PLANNING.md).

---

## Reactive Streams

webtransport4j also exposes a Reactive Streams programming model.

```java
WebTransportServer server =
    WebTransportServer.builder()
        .port(4433)
        .ssl(
            "server-key.pem",
            "server-cert.pem"
        )
        .reactiveHandler(
            "/events",
            eventHandler
        )
        .build();
```

This allows WebTransport events to participate in existing reactive pipelines without changing the underlying transport model.

See **[API_GUIDE.md](API_GUIDE.md)** for the complete reactive API.

---

## Spring Boot

webtransport4j includes Spring Boot integration for application lifecycle management and declarative endpoints.

```properties
webtransport4j.port=4433

webtransport4j.ssl-key-path=/etc/webtransport/key.pem
webtransport4j.ssl-cert-path=/etc/webtransport/cert.pem

webtransport4j.allowed-origins=https://example.com

webtransport4j.transport=auto

webtransport4j.idle-timeout-seconds=60

webtransport4j.max-streams-bidi=500
webtransport4j.max-streams-uni=500
```

Endpoints can be registered declaratively:

```java
@WebTransportEndpoint(path = "/events")
@Component
public final class EventsEndpoint
        implements WebTransportHandler {

    @Override
    public void onSessionReady(
        WebTransportSession session) {

        // Session is ready.
    }
}
```

See **[API_GUIDE.md](API_GUIDE.md)** for complete Spring Boot examples.

---

## Interoperability

A transport implementation should be tested against independent implementations rather than only against itself.

The repository includes interoperability tooling under [`interop/`](interop/).

```text
interop/
├── README.md                      # Detailed interop documentation
├── run_tests.sh                   # Unified interop test runner
├── python/                        # Python Draft-17 test suite & clients
│   ├── interop_test_suite.py      # Full 30-test Draft-17 matrix
│   ├── benchmarks/                # Performance benchmarks
│   ├── examples/                  # Real-world chat and voice demos
│   └── diagnostics/               # Diagnostic & stream probe scripts
├── go/                            # Go client & throughput benchmarks
│   ├── client.go
│   └── throughput/
└── browser/                       # Browser WebTransport test console
    └── native-wt-test.html
```

Current interoperability coverage includes:

| Capability                             | Coverage |
| -------------------------------------- | :------: |
| Session establishment                  |     ✓    |
| Client → server bidirectional streams  |     ✓    |
| Client → server unidirectional streams |     ✓    |
| Server → client bidirectional streams  |     ✓    |
| Server → client unidirectional streams |     ✓    |
| Datagrams                              |     ✓    |
| Concurrent streams                     |     ✓    |
| Large payload integrity                |     ✓    |
| Stream-limit / flow-control behavior   |     ✓    |
| Idle connection behavior               |     ✓    |
| Independent stream behavior            |     ✓    |
| Browser API testing                    |     ✓    |
| Go implementation testing              |     ✓    |
| Python implementation testing          |     ✓    |

The Go interoperability client uses **webtransport-go / quic-go**, while the Python suite exercises the server using an independent Python WebTransport implementation.

---

## Local browser testing

WebTransport requires a secure context.

For local development, [`mkcert`](https://github.com/FiloSottile/mkcert) provides a convenient way to create a locally trusted certificate.

### Generate a localhost certificate

```bash
brew install mkcert
mkcert -install

mkcert \
  -key-file localhost-key.pem \
  -cert-file localhost.pem \
  localhost 127.0.0.1 ::1
```

Start webtransport4j using:

```java
WebTransportServer.builder()
    .port(4433)
    .ssl(
        "localhost-key.pem",
        "localhost.pem"
    )
    .handler(
        "/test",
        handler
    )
    .build();
```

Serve the browser interoperability page over HTTPS:

```bash
npx http-server interop \
    -S \
    -C localhost.pem \
    -K localhost-key.pem \
    -p 8443
```

Open:

```text
https://localhost:8443/native-wt-test.html
```

### Firefox

When using Firefox for local WebTransport testing, import the `mkcert` root CA into Firefox if it is not already trusted by the browser.

Open:

```text
Settings
  → Privacy & Security
  → Certificates
  → View Certificates
  → Authorities
```

Import the root CA generated by `mkcert`.

You can locate it with:

```bash
mkcert -CAROOT
```

For local HTTP/3 testing, the following preferences may also be required.

Open:

```text
about:config
```

and verify:

```text
network.http.http3.disable_when_third_party_roots_found = false
network.http.http3.enable_localhost = true
network.http.http3.enabled = true
```

> [!NOTE]
> Firefox behavior and HTTP/3 development preferences may change between browser versions. These settings are intended for local development and troubleshooting.

---

## Protocol stack

webtransport4j builds on Netty's HTTP/3 and QUIC implementations rather than reimplementing the underlying network stack.

```mermaid
block-beta
    columns 1

    A["Application"]
    B["webtransport4j API"]
    C["WebTransport over HTTP/3"]
    D["Netty HTTP/3"]
    E["Netty QUIC"]
    F["TLS 1.3"]
    G["UDP / Native Transport"]

    A --> B
    B --> C
    C --> D
    D --> E
    E --> F
    F --> G
```

Relevant standards:

* [WebTransport over HTTP/3](https://datatracker.ietf.org/doc/draft-ietf-webtrans-http3/)
* [WebTransport Protocol Framework](https://datatracker.ietf.org/doc/draft-ietf-webtrans-overview/)
* [HTTP/3 — RFC 9114](https://www.rfc-editor.org/rfc/rfc9114)
* [QUIC — RFC 9000](https://www.rfc-editor.org/rfc/rfc9000)
* [Using TLS to Secure QUIC — RFC 9001](https://www.rfc-editor.org/rfc/rfc9001)

---

## Project status

> [!IMPORTANT]
> **webtransport4j is currently pre-1.0.**
>
> The implementation is available for development, interoperability testing, experimentation, and early integration. API compatibility is not yet guaranteed between development releases.

The WebTransport over HTTP/3 specification is still progressing through the IETF standardization process.

```text
WebTransport draft
        │
        ▼
IETF WebTransport WG
        │
        ▼
      IESG
        │
        ▼
       RFC
        │
        ▼
 webtransport4j 1.0
```

The core WebTransport transport model is already implemented. Development toward 1.0 is focused primarily on specification alignment, interoperability, validation, benchmarking, documentation, and API stabilization.

### Road to 1.0

```text
 Core session support                  DONE
 Bidirectional streams                DONE
 Unidirectional streams               DONE
 Datagrams                            DONE
 Stream priority (RFC 9218)           DONE
 Client-initiated streams             DONE
 Server-initiated streams             DONE
 Browser interoperability             DONE
 Cross-implementation testing         DONE
 Reactive API                         DONE
 Spring integration                   DONE

 Extended interoperability             ↻
 Extended performance benchmarking     ↻
 Final RFC alignment                   WAITING ON IETF
 Public API stability review           ↻
 Production documentation              ↻

 1.0.0                                 AFTER RFC ALIGNMENT
```

---

## Benchmarking

The repository contains both JVM microbenchmark infrastructure and end-to-end throughput tooling.

### JMH

```bash
mvn test -Pbench
```

### Interoperability / throughput

Additional tooling lives under:

```text
interop/go/throughput/
```

### Datagram & Multi-Socket Benchmarks

Automated throughput, ZGC, and multi-socket sharding runner scripts are located in [`scripts/benchmarks/`](scripts/benchmarks/):

```bash
# Multi-socket sharding benchmark (SO_REUSEPORT)
./scripts/benchmarks/run_multisocket_benchmark.sh

# 22-core hardware socket mapping benchmark suite
./scripts/benchmarks/run_22core_benchmark.sh
```

Generated markdown reports are recorded in [`docs/benchmarks/`](docs/benchmarks/).

Performance numbers should always be published together with enough information to reproduce them:

```text
Hardware
CPU allocation
Memory
Operating system
Kernel
JDK version
GC
Netty version
Native transport
Payload size
Stream count
Connection count
Network conditions
```

For that reason, webtransport4j avoids unqualified throughput or latency claims in this README.

A broader benchmark suite is planned as part of the work leading to the 1.0 release.

---

## Production deployment

> [!WARNING]
> WebTransport uses HTTP/3 over QUIC and therefore requires **UDP connectivity** between clients and the server. Infrastructure that only forwards TCP traffic is not sufficient.

```mermaid
flowchart LR
    Client["Client"]
        --> Internet["Internet"]
        --> FW["Firewall / Load Balancer"]
        -->|"HTTP/3 over UDP"| WT["webtransport4j"]

    WT --> App["Application"]
```

Before production deployment, validate:

* UDP reachability
* HTTP/3 and WebTransport support through proxies and load balancers
* TLS certificate management
* operating-system file-descriptor limits
* UDP receive and send buffer limits
* QUIC connection limits
* stream limits
* idle timeouts
* application backpressure
* memory limits
* metrics and observability
* graceful shutdown behavior

### TLS certificate configuration

> [!WARNING]
> **Do not use hardcoded developer certificate paths or locally generated self-signed certificates in production.**
>
> Use certificates issued for the deployment environment and provide their locations through application configuration, environment variables, secrets management, or JVM properties.

For example:

```bash
-Dwebtransport4j.ssl.cert.path=/etc/letsencrypt/live/yourdomain.com/fullchain.pem
-Dwebtransport4j.ssl.key.path=/etc/letsencrypt/live/yourdomain.com/privkey.pem
```

Private keys should not be committed to source control.

### Linux file descriptors and UDP buffers

High-concurrency QUIC servers can be constrained by operating-system defaults.

For workloads involving a large number of concurrent sessions, review both the process file-descriptor limit and Linux UDP socket-buffer limits.

An example high-concurrency baseline is:

```bash
# Increase process file-descriptor limit
ulimit -n 1048576
```

Example Linux UDP buffer settings:

```bash
sudo sysctl -w net.core.rmem_max=16777216
sudo sysctl -w net.core.wmem_max=16777216

sudo sysctl -w net.core.rmem_default=8388608
sudo sysctl -w net.core.wmem_default=8388608
```

These values correspond to:

```text
Maximum receive buffer      16 MiB
Maximum send buffer         16 MiB
Default receive buffer       8 MiB
Default send buffer          8 MiB
```

> [!IMPORTANT]
> These values are examples, not universal requirements.
>
> Appropriate limits depend on connection count, traffic pattern, payload size, host memory, kernel version, network interface, and deployment architecture. Benchmark the actual workload and tune accordingly.

For persistent configuration, use the operating system's standard `sysctl` configuration mechanism rather than relying only on runtime commands.

---

## Security

QUIC uses TLS 1.3 as part of the protocol.

For production deployments:

* use certificates issued for the deployment environment;
* keep private keys outside source control;
* configure trusted WebTransport origins;
* expose only the required UDP ports;
* terminate QUIC only at infrastructure that explicitly supports HTTP/3 and WebTransport;
* apply application authentication and authorization at the WebTransport endpoint.

Developer certificates generated for localhost must not be used in production.

### Zero-Downtime TLS Certificate Hot-Reload

WebTransport4J automatically monitors SSL certificates on disk using [`TlsCertificateWatcher`](file:///Users/sam/Documents/GitHub/webtransport4j/src/main/java/io/github/webtransport4j/server/TlsCertificateWatcher.java). When certificate files (e.g., Let's Encrypt, cert-manager) are renewed on disk, the server reloads the active `QuicSslContext` dynamically without dropping established client sessions or requiring a server restart:

```properties
webtransport4j.ssl.hot_reload.enabled=true
webtransport4j.ssl.hot_reload.interval_secs=5
```

### Kubernetes Health Probes & Readiness

WebTransport4J provides native probe evaluation via [`WebTransportHealthCheck`](file:///Users/sam/Documents/GitHub/webtransport4j/src/main/java/io/github/webtransport4j/health/WebTransportHealthCheck.java):

* **Liveness Probe (`/healthz`)**: `WebTransportHealthCheck.isAlive(server)` confirms the Netty event loop and QUIC server are running.
* **Readiness Probe (`/readyz`)**: `WebTransportHealthCheck.isReady(server)` verifies the server is running and not in a draining phase.
* **Detailed Telemetry**: `WebTransportHealthCheck.getHealthDetails(server)` returns a structured status map (port, active sessions, draining status, acceptance flag) suitable for Spring Boot Actuator or MicroProfile Health.

### Observability & Metrics SPI

Metrics are exported through the zero-dependency SPI [`WebTransportMetricsListener`](file:///Users/sam/Documents/GitHub/webtransport4j/src/main/java/io/github/webtransport4j/api/WebTransportMetricsListener.java):
* **Micrometer**: [`WebTransportMicrometerMetricsListener`](file:///Users/sam/Documents/GitHub/webtransport4j/src/main/java/io/github/webtransport4j/metrics/WebTransportMicrometerMetricsListener.java) bridges sessions, streams, datagrams, and migrations to Prometheus, Grafana, and Datadog.
* **OpenTelemetry**: [`WebTransportOpenTelemetryTracer`](file:///Users/sam/Documents/GitHub/webtransport4j/src/main/java/io/github/webtransport4j/observability/otlp/WebTransportOpenTelemetryTracer.java) and [`WebTransportOtlpMetricsListener`](file:///Users/sam/Documents/GitHub/webtransport4j/src/main/java/io/github/webtransport4j/observability/otlp/WebTransportOtlpMetricsListener.java) provide distributed tracing and OTLP metric streaming.

---

## Documentation

<table>
<tr>
<td width="50%" valign="top">

### API Guide

Core API, streams, sessions, datagrams, asynchronous programming, and integration examples.

**[Read API_GUIDE.md →](API_GUIDE.md)**

</td>
<td width="50%" valign="top">

### Interoperability

Browser, Python, and Go clients plus stream, datagram, and transport test tooling.

**[Browse interop/ →](interop/)**

</td>
</tr>
</table>

---

## Building the project

The repository uses Maven.

```bash
git clone https://github.com/webtransport4j/webtransport4j.git
cd webtransport4j

mvn clean verify
```

Run the benchmark profile:

```bash
mvn test -Pbench
```

### Java Compatibility Matrix

`webtransport4j` employs **Multi-Release JARs ([JEP 238](https://openjdk.org/jeps/238))** to combine a broad legacy baseline with zero-overhead optimizations on modern JVMs.

#### Runtime Compatibility

| Java Version | Bytecode Loaded | Classification | MR-JAR Layer | Supported Features & Optimizations | CI Automated Validation |
| :--- | :---: | :--- | :--- | :--- | :--- |
| **Java 8** | `52.0` | Baseline LTS | Root JAR | Netty 4.2 Core, NIO/Epoll/KQueue, Reactive Streams | Real Temurin 8 Downstream Smoke Test |
| **Java 11** | `52.0` | Enterprise LTS | Root JAR (fallback) | Baseline features, improved GC / container support | Verified via byte-level class analysis |
| **Java 17** | `52.0` | Enterprise LTS | Root JAR (fallback) | Baseline features, strong encapsulation | GitHub Actions Matrix (Linux, macOS, Windows) |
| **Java 21** | `52.0` | Enterprise LTS | Root JAR (fallback) | Baseline features, Project Loom Virtual Threads | GitHub Actions Matrix (Linux, macOS, Windows) |
| **Java 25+** | `69.0` | Next-Gen OpenJDK | `META-INF/versions/25/` | Vectorized memory slicing, enhanced JIT intrinsics | GitHub Actions Matrix & Release Packaging |

#### Build-Time vs. Runtime Separation

* **Build Toolchain Requirement (JDK 17+)**:
  * Compiling the repository and executing the full test suite requires **JDK 17 or higher** (JDK 25 recommended for compiling both Java 8 and Java 25 source trees).
  * **Why?** The build uses `javac --release 8` and `javac --release 25` cross-compilation flags (introduced in Java 9), Maven Compiler Plugin 3.15, Checkstyle 3.6, and modern testing harnesses that do not execute on a Java 8 build environment.
* **Runtime Consumer Requirement (Java 8+)**:
  * Downstream applications consuming `webtransport4j` as a Maven or Gradle dependency can run on **Java 8 or higher**.
  * No modern JDK is required by end users to run the library.

#### Multi-Release JAR (MR-JAR, JEP 238) Architecture

The packaged artifact exposes different classes depending on the runtime JVM without requiring separate artifact coordinates:

```text
webtransport4j-0.1.0.jar
├── META-INF/
│   ├── MANIFEST.MF                     <── Contains: "Multi-Release: true"
│   └── versions/
│       └── 25/
│           └── ... (Bytecode 69 / Java 25)  <── Loaded ONLY by Java 25+ JVMs
└── io/github/webtransport4j/
    └── ... (Bytecode 52 / Java 8)       <── Loaded by Java 8, 11, 17, 21
```

* **On Java 8**: The JVM has no concept of Multi-Release JARs. It completely ignores `META-INF/versions/` and executes the baseline bytecode (major version `52`).
* **On Java 11 / 17 / 21**: The JVM reads `Multi-Release: true`, inspects `META-INF/versions/`, sees no version directory matching $\le$ its version, and safely falls back to the Java 8 baseline bytecode.
* **On Java 25+**: The JVM automatically overrides baseline classes with the performance-optimized implementations in `META-INF/versions/25/`.

#### Continuous Verification Pipeline

To ensure 100% guarantee against bytecode corruption or runtime incompatibilities, every build in CI enforces:
1. **`jar --validate`**: Runs the OpenJDK validation utility during `verify` to confirm that all versioned classes share identical public API signatures with the baseline tree.
2. **`scripts/verify-release-artifact.py`**: Validates that all root class files are strictly bytecode version 52, versioned classes are version 69, and no forbidden OS-specific classifier tokens exist in the POM.
3. **Automated Java 8 Downstream Smoke Test**: Switches runner environment to official **Eclipse Temurin JDK 8**, compiles a consumer project with `source=8, target=8`, and executes [Java8ConsumerSmoke.java](config/release-smoke/src/main/java/io/github/webtransport4j/smoke/Java8ConsumerSmoke.java) on a real Java 8 JVM.

---

## Contributing

Protocol implementations benefit particularly from independent interoperability testing.

Useful contributions include:

* protocol interoperability reports;
* browser compatibility findings;
* failing test cases;
* QUIC or HTTP/3 edge cases;
* performance profiles;
* memory and allocation profiles;
* documentation corrections;
* implementation improvements.

When filing a protocol-related issue, include:

```text
webtransport4j commit/version
JDK version
OS and architecture
client implementation
client/browser version
transport in use
reproduction steps
relevant logs
```

Pull requests that change protocol behavior should include tests where practical.

---

## Enterprise Governance & Architecture Decision Records (ADRs)

Key architectural decisions and production operational procedures are documented in:
- **[SRE Runbook](RUNBOOK.md)**: Production incident playbooks, alerting rules, kernel tuning parameters, and triage procedures.
- **[Capacity Planning Guide](CAPACITY_PLANNING.md)**: Quantitative sizing formulas, resource requirements, and OS limits from 1k to 100k concurrent sessions.
- **[Architecture Decision Records](docs/adr/)**:
  - [ADR 0001: Netty Incubator QUIC & Quiche Native Engine](docs/adr/0001-netty-incubator-quic-codec.md)
  - [ADR 0002: Zero-Copy Buffer Lifecycle & Reference Counting](docs/adr/0002-zero-copy-buffer-lifecycle.md)
  - [ADR 0003: Unified Observability via WebTransportMetricsListener](docs/adr/0003-unified-observability-micrometer.md)
  - [ADR 0004: Adaptive Overload Protection, Circuit Breaking & QoS Datagram Eviction](docs/adr/0004-adaptive-overload-protection-and-circuit-breaking.md)
  - [ADR 0005: Stateless QUIC Token Secret Coordination & Cluster Broadcast Bridge](docs/adr/0005-stateless-quic-clustering-token-secrets.md)

---

## Protocol development

WebTransport itself is still being standardized by the IETF WebTransport Working Group.

webtransport4j tracks that work so that protocol changes can be incorporated as the specification progresses toward RFC publication.

**[WebTransport over HTTP/3 — IETF Datatracker](https://datatracker.ietf.org/doc/draft-ietf-webtrans-http3/)**

---

## License

Licensed under the **Apache License, Version 2.0**.

See [LICENSE](LICENSE) for the full license text.

---

<p align="center">
  <strong>webtransport4j</strong><br>
  WebTransport · HTTP/3 · QUIC · Java
</p>

<p align="center">
  <a href="API_GUIDE.md">Documentation</a>
  ·
  <a href="interop/">Interop</a>
  ·
  <a href="https://github.com/webtransport4j/webtransport4j/issues">Issues</a>
  ·
  <a href="https://datatracker.ietf.org/doc/draft-ietf-webtrans-http3/">Specification</a>
</p>

## Concurrency verification

Bounded TLA+ models cover server startup/stop ownership, session admission
during drain, message dispatching, reactive publishers, TLS reload, flow control, async
metrics, and configuration reload. Run safety, liveness, and known-broken negative controls with:

```sh
python3 verification/tla/check.py --jar /path/to/tla2tools.jar
```

See [the model guide](verification/tla/README.md) for the pinned checker download,
implementation mapping, and verification limits. CI runs these checks for changes
to the transport server, session API, or models.

[Java concurrency verification](verification/concurrency/README.md) adds deterministic
race tests, bounded model-based histories, an isolated JCStress harness, and real
QUIC integration tests for these areas. [Recorded results](verification/concurrency/RESULTS.md)
include before/after race findings; passing TLA+ abstractions do not establish
Java implementation correctness.
