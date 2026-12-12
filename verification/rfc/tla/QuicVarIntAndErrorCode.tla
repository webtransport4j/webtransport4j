---------------- MODULE QuicVarIntAndErrorCode ----------------
(*
 * Formal specification of:
 *   1. QUIC Variable-Length Integer bounds & width selection (RFC 9000 Section 16)
 *   2. WebTransport over HTTP/3 Application Error Code Mapping & GREASE avoidance
 *      (draft-ietf-webtrans-http3-17 Section 4.4 & Section 9.5)
 *
 * Uses a scaled-down finite domain for TLC exhaustive model checking while preserving
 * the exact algebraic structure of the RFC 9000 / Draft-17 formulas:
 *   - Java: webTransportCodeToHttpCode(n) = WT_ERROR_FIRST + n + (n \div 30)
 *   - Java: httpCodeToWebTransportCode(h) = (h - WT_ERROR_FIRST) - ((h - WT_ERROR_FIRST) \div 31)
 *   - GREASE condition: (h - 33) % 31 = 0  (i.e. 0x1f * N + 0x21)
 *
 * Note: 0x52e4a40fa8db mod 31 = 3, which is congruent to (0x21 + 1) mod 31 = 3,
 * so WT_ERROR_FIRST is immediately after a GREASE codepoint (0x52e4a40fa8da is GREASE).
 * Every 30 application codes cross 1 GREASE codepoint, so skipping GREASE adds (n \div 30).
 *)
EXTENDS Integers, Sequences

CONSTANTS
    MaxAppCode,      \* Bounded application error code domain, e.g. 95 (covers > 3 GREASE intervals of 30)
    WtErrorFirst,    \* Congruent to 3 mod 31, e.g. 34 (since 33 = 0x21 is GREASE)
    SkipGrease       \* TRUE for conforming implementation, FALSE for negative control

VARIABLES
    appCode,
    httpCode,
    roundTripCode,
    varIntVal,
    varIntBytes,
    step

vars == <<appCode, httpCode, roundTripCode, varIntVal, varIntBytes, step>>

\* Expected last codepoint for MaxAppCode: WtErrorFirst + MaxAppCode + (MaxAppCode \div 30)
WtErrorLast == WtErrorFirst + MaxAppCode + (MaxAppCode \div 30)

\* RFC 9114 Section 8.1 / Draft-17 Section 4.4 GREASE predicate: h = 31*k + 33
IsGrease(h) == (h >= 33) /\ ((h - 33) % 31 = 0)

\* Draft-17 Section 4.4 / WebTransportUtils.webTransportCodeToHttpCode
MapToHttp(n) ==
    IF SkipGrease
    THEN WtErrorFirst + n + (n \div 30)
    ELSE WtErrorFirst + n

\* Draft-17 Section 4.4 / WebTransportUtils.httpCodeToWebTransportCode
MapToApp(h) ==
    LET shifted == h - WtErrorFirst
    IN shifted - (shifted \div 31)

\* RFC 9000 Section 16 VarInt byte width (1, 2, 4, 8)
VarIntWidth(v) ==
    IF v < 64 THEN 1
    ELSE IF v < 16384 THEN 2
    ELSE IF v < 1073741824 THEN 4
    ELSE 8

Init ==
    /\ appCode = 0
    /\ httpCode = MapToHttp(0)
    /\ roundTripCode = 0
    /\ varIntVal = 0
    /\ varIntBytes = 1
    /\ step = "ready"

EncodeAndDecodeError(n) ==
    /\ step = "ready"
    /\ appCode' = n
    /\ httpCode' = MapToHttp(n)
    /\ roundTripCode' = MapToApp(MapToHttp(n))
    /\ UNCHANGED <<varIntVal, varIntBytes, step>>

CheckVarInt(v) ==
    /\ step = "ready"
    /\ varIntVal' = v
    /\ varIntBytes' = VarIntWidth(v)
    /\ UNCHANGED <<appCode, httpCode, roundTripCode, step>>

Next ==
    \/ (\E n \in 0..MaxAppCode : EncodeAndDecodeError(n))
    \/ (\E v \in {0, 1, 63, 64, 16383, 16384, 1073741823, 1073741824} : CheckVarInt(v))

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ appCode \in 0..MaxAppCode
    /\ httpCode \in WtErrorFirst..WtErrorLast
    /\ roundTripCode \in Nat
    /\ varIntBytes \in {1, 2, 4, 8}

\* Safety 1: Every mapped HTTP/3 error code falls strictly within [WT_ERROR_FIRST, WT_ERROR_LAST]
RangeSafety ==
    (httpCode >= WtErrorFirst) /\ (httpCode <= WtErrorLast)

\* Safety 2: Mapped HTTP/3 error codes NEVER collide with HTTP/3 GREASE codepoints (0x1f * N + 0x21)
NeverGreased ==
    ~IsGrease(httpCode)

\* Safety 3: Round-trip bijection decode(encode(n)) == n
BijectionSafety ==
    roundTripCode = appCode

\* Safety 4: RFC 9000 Section 16 VarInt width matches boundary powers of 2
VarIntWidthSafety ==
    /\ (varIntVal < 64) => (varIntBytes = 1)
    /\ (varIntVal >= 64 /\ varIntVal < 16384) => (varIntBytes = 2)
    /\ (varIntVal >= 16384 /\ varIntVal < 1073741824) => (varIntBytes = 4)
    /\ (varIntVal >= 1073741824) => (varIntBytes = 8)

=============================================================================
