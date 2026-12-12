# External RFC & Draft-17 Formal Verification

This directory provides **external formal verification** of WebTransport4J against:
- **QUIC** (`RFC 9000` §4, §16)
- **HTTP/3** (`RFC 9114` §4.3.1, §6.2, §7.2, §8.1) & **QPACK** (`RFC 9204` §4.2)
- **HTTP Datagrams and Capsules** (`RFC 9297` §2.1.1, §3.2, §3.3)
- **Bootstrapping WebSockets / Extended CONNECT** (`RFC 8441` §3 / `RFC 9220`)
- **WebTransport over HTTP/3** (`draft-ietf-webtrans-http3-17`)

## Components

1. **TLA+ Protocol Models (`verification/rfc/tla/`)**:
   - `QuicVarIntAndErrorCode.tla`: Verifies QUIC 62-bit VarInt width boundaries and Draft-17 `WT_APPLICATION_ERROR` bijection & HTTP/3 GREASE avoidance.
   - `WebTransportSessionProtocol.tla`: Verifies `INIT -> CONNECTING -> OPEN -> DRAINING -> CLOSED` state machine, settings precondition, `H3_FRAME_UNEXPECTED` guard for `WT_STREAM`, and session termination liveness.
   - `QuicWebTransportFlowControl.tla`: Verifies session-level `WT_MAX_DATA` and stream-count `WT_MAX_STREAMS_*` monotonicity and credit enforcement.
2. **External JML Formal Specifications (`verification/jml/`)**:
   - **135 non-empty `.jml` files** covering 100% of `src/main` classes (`src/main/java`, `src/main/java-11`, `src/main/java-25`) with ~9,800 lines and 1,400+ method, constructor, field (`spec_public`), and `invariant` JML contract blocks.
   - `verification/jml/run_openjml.sh`:
     - **Phase 1 (`openjml --check`)**: Typechecks all 134 `src/main/java` files against their matching `.jml` specifications (0 vacuous `requires true;` / `ensures true;` / `invariant true;` clauses allowed).
     - **Phase 2 (`openjml --esc`)**: Proves 23 core classes across `server`, `api`, `security`, `cluster`, `resilience`, and `spring` (`WebTransportProtocolSpec`, `WebTransportUtils`, `WebTransportStreamResetException`, `StreamPriority`, `SessionFlowControlPolicy`, `WebTransportCapsule`, `IpBloomFilter`, `ServerIdConnectionIdGenerator`, `ByteArrayBinarySource`, `ByteBufferBinarySource`, `WebTransportDatagramFrame`, `WebTransportStreamFrame`, `WebTransportKeyExporter`, `OriginValidator`, `BinarySource`, `NoOpWebTransportMetricsListener`, `EmptyPublisher`, `StreamBackpressureException`, `DefaultSessionRequestContext`, `ClientAuthMode`, `StaticTokenSecretProvider`, `AdaptiveCircuitBreaker`, `WebTransportProperties`) using OpenJML 21.0.30 + Z3 SMT.
3. **All-Project-File Verifier (`verification/rfc/verify_project.py`)**:
   - Executes all TLC model checks and negative controls with pinned `tla2tools.jar` (v1.8.0).
   - Verifies algebraic properties of QUIC VarInts and Draft-17 error-code mapping.
   - Cross-checks all 62 normative wire constants in `WebTransportProtocolSpec.java`.
   - Audits **all 262** Java source files across `src/main`, `src/test`, and `src/jmh` for structural integrity, protocol guard contracts, safety invariants, and **non-empty JML specification coverage** (rejecting empty `.jml` shells).

## Run Locally

```sh
curl -fL https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar -o /tmp/tla2tools.jar
python3 verification/rfc/verify_project.py --jar /tmp/tla2tools.jar --output /tmp/webtransport4j-rfc
```
