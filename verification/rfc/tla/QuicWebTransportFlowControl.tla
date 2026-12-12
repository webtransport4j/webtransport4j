---------------- MODULE QuicWebTransportFlowControl ----------------
(*
 * Formal specification of QUIC (RFC 9000 §4) and WebTransport over HTTP/3
 * (draft-ietf-webtrans-http3-17 §5) multi-level flow control:
 *   - Session-level data credit (SETTINGS_WT_INITIAL_MAX_DATA / WT_MAX_DATA 0x190b4d3d)
 *   - Stream-count credit (SETTINGS_WT_INITIAL_MAX_STREAMS_* / WT_MAX_STREAMS_* 0x190b4d3f..40)
 *   - Strict monotonicity of granted limits (WebTransportProtocolSpec.isStrictlyIncreasingLimit)
 *   - WT_FLOW_CONTROL_ERROR (0x045d4487) enforcement on peer credit violation
 *)
EXTENDS Naturals

CONSTANTS
    InitialDataLimit,
    MaxDataLimit,
    InitialStreamLimit,
    MaxStreamLimit,
    EnforceLimits,         \* TRUE for conforming server; FALSE for negative control
    EnforceMonotonicity    \* TRUE for conforming server; FALSE for negative control

VARIABLES
    dataLimit,
    dataUsed,
    streamLimit,
    streamsUsed,
    flowControlError

vars == <<dataLimit, dataUsed, streamLimit, streamsUsed, flowControlError>>

Init ==
    /\ dataLimit = InitialDataLimit
    /\ dataUsed = 0
    /\ streamLimit = InitialStreamLimit
    /\ streamsUsed = 0
    /\ flowControlError = FALSE

\* Draft-17 §5.6.4: Grant additional WT_MAX_DATA credit (strictly increasing)
GrantData(newLimit) ==
    /\ ~flowControlError
    /\ newLimit \in 0..MaxDataLimit
    /\ IF EnforceMonotonicity THEN newLimit > dataLimit ELSE TRUE
    /\ dataLimit' = newLimit
    /\ UNCHANGED <<dataUsed, streamLimit, streamsUsed, flowControlError>>

\* Draft-17 §5.6.2: Grant additional WT_MAX_STREAMS credit (strictly increasing)
GrantStreams(newLimit) ==
    /\ ~flowControlError
    /\ newLimit \in 0..MaxStreamLimit
    /\ IF EnforceMonotonicity THEN newLimit > streamLimit ELSE TRUE
    /\ streamLimit' = newLimit
    /\ UNCHANGED <<dataLimit, dataUsed, streamsUsed, flowControlError>>

\* Peer sends data within or exceeding WT_MAX_DATA
ReceiveData(bytes) ==
    /\ ~flowControlError
    /\ bytes \in 1..MaxDataLimit
    /\ IF dataUsed + bytes <= dataLimit
       THEN /\ dataUsed' = dataUsed + bytes
            /\ UNCHANGED <<dataLimit, streamLimit, streamsUsed, flowControlError>>
       ELSE IF EnforceLimits
            THEN /\ flowControlError' = TRUE
                 /\ UNCHANGED <<dataLimit, dataUsed, streamLimit, streamsUsed>>
            ELSE /\ dataUsed' = dataUsed + bytes
                 /\ UNCHANGED <<dataLimit, streamLimit, streamsUsed, flowControlError>>

\* Peer opens a stream within or exceeding WT_MAX_STREAMS
OpenPeerStream ==
    /\ ~flowControlError
    /\ IF streamsUsed + 1 <= streamLimit
       THEN /\ streamsUsed' = streamsUsed + 1
            /\ UNCHANGED <<dataLimit, dataUsed, streamLimit, flowControlError>>
       ELSE IF EnforceLimits
            THEN /\ flowControlError' = TRUE
                 /\ UNCHANGED <<dataLimit, dataUsed, streamLimit, streamsUsed>>
            ELSE /\ streamsUsed' = streamsUsed + 1
                 /\ UNCHANGED <<dataLimit, dataUsed, streamLimit, flowControlError>>

Next ==
    \/ (\E n \in 0..MaxDataLimit : GrantData(n))
    \/ (\E s \in 0..MaxStreamLimit : GrantStreams(s))
    \/ (\E b \in 1..MaxDataLimit : ReceiveData(b))
    \/ OpenPeerStream

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ dataLimit \in 0..MaxDataLimit
    /\ dataUsed \in Nat
    /\ streamLimit \in 0..MaxStreamLimit
    /\ streamsUsed \in Nat
    /\ flowControlError \in BOOLEAN

\* Safety 1 (Draft-17 §5.6.4): Consumed session data never exceeds granted WT_MAX_DATA
DataCreditBound == dataUsed <= dataLimit

\* Safety 2 (Draft-17 §5.6.2): Opened streams never exceed granted WT_MAX_STREAMS
StreamCreditBound == streamsUsed <= streamLimit

\* Temporal Safety (Draft-17 §5.6.1): Granted limits never decrease
MonotonicLimits == [][dataLimit' >= dataLimit /\ streamLimit' >= streamLimit]_vars

=============================================================================
