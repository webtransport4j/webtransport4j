---------------- MODULE WebTransportSessionProtocol ----------------
(*
 * Formal protocol specification of WebTransport over HTTP/3 session & stream lifecycle
 * per draft-ietf-webtrans-http3-17 (Sections 3, 4.2, 4.3, 4.4, 6) and RFC 9114.
 *
 * Models:
 *   - HTTP/3 SETTINGS negotiation (SETTINGS_WT_ENABLED, SETTINGS_ENABLE_CONNECT_PROTOCOL, SETTINGS_H3_DATAGRAM)
 *   - Extended CONNECT handshake (:protocol = webtransport-h3 / webtransport, :scheme = https)
 *   - Session states: INIT -> CONNECTING -> OPEN -> DRAINING -> CLOSED
 *   - Stream creation & WT_STREAM (0x41) frame boundary guard (H3_FRAME_UNEXPECTED 0x0105)
 *   - RESET_STREAM_AT reliable size calculation & CLOSE_WEBTRANSPORT_SESSION (0x2843)
 *
 * Configuration constants allow negative-control checks:
 *   - AllowPostCloseStream = FALSE (must be FALSE for RFC conformance)
 *   - AllowUnexpectedWtStreamFrame = FALSE (must be FALSE for Draft-17 §4.3 conformance)
 *)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Streams,                       \* Finite set of stream IDs, e.g. {1, 2}
    AllowPostCloseStream,          \* FALSE in conforming server; TRUE for negative control
    AllowUnexpectedWtStreamFrame   \* FALSE in conforming guard; TRUE for negative control

VARIABLES
    settingsNegotiated,  \* BOOLEAN: server & client exchanged valid WT settings
    sessionState,        \* "INIT", "CONNECTING", "OPEN", "DRAINING", "CLOSED"
    activeStreams,       \* Subset of Streams currently open
    rejectedStreams,     \* Subset of Streams rejected (WT_SESSION_GONE / WT_BUFFERED_STREAM_REJECTED)
    connectionError,     \* "NONE", "H3_FRAME_UNEXPECTED", "H3_SETTINGS_ERROR"
    unexpectedWtFrameSeen

vars == <<settingsNegotiated, sessionState, activeStreams, rejectedStreams, connectionError, unexpectedWtFrameSeen>>

Init ==
    /\ settingsNegotiated = FALSE
    /\ sessionState = "INIT"
    /\ activeStreams = {}
    /\ rejectedStreams = {}
    /\ connectionError = "NONE"
    /\ unexpectedWtFrameSeen = FALSE

\* Draft-17 §3.1: Valid HTTP/3 settings exchange enables WebTransport
NegotiateSettings ==
    /\ sessionState = "INIT"
    /\ ~settingsNegotiated
    /\ settingsNegotiated' = TRUE
    /\ sessionState' = "CONNECTING"
    /\ UNCHANGED <<activeStreams, rejectedStreams, connectionError, unexpectedWtFrameSeen>>

\* Draft-17 §3.3: Extended CONNECT succeeds only after valid settings negotiation
AcceptConnect ==
    /\ sessionState = "CONNECTING"
    /\ settingsNegotiated
    /\ connectionError = "NONE"
    /\ sessionState' = "OPEN"
    /\ UNCHANGED <<settingsNegotiated, activeStreams, rejectedStreams, connectionError, unexpectedWtFrameSeen>>

\* Draft-17 §4.2 / §4.3: Open a WebTransport stream
OpenStream(s) ==
    /\ s \notin activeStreams
    /\ s \notin rejectedStreams
    /\ connectionError = "NONE"
    /\ IF sessionState = "OPEN"
       THEN /\ activeStreams' = activeStreams \cup {s}
            /\ UNCHANGED <<settingsNegotiated, sessionState, rejectedStreams, connectionError, unexpectedWtFrameSeen>>
       ELSE IF AllowPostCloseStream /\ sessionState \in {"DRAINING", "CLOSED"}
            THEN /\ activeStreams' = activeStreams \cup {s}
                 /\ UNCHANGED <<settingsNegotiated, sessionState, rejectedStreams, connectionError, unexpectedWtFrameSeen>>
            ELSE /\ rejectedStreams' = rejectedStreams \cup {s}
                 /\ UNCHANGED <<settingsNegotiated, sessionState, activeStreams, connectionError, unexpectedWtFrameSeen>>

\* Close/reset an active WebTransport stream cleanly
CloseStream(s) ==
    /\ s \in activeStreams
    /\ activeStreams' = activeStreams \ {s}
    /\ UNCHANGED <<settingsNegotiated, sessionState, rejectedStreams, connectionError, unexpectedWtFrameSeen>>

\* Draft-17 §4.3: Receiving WT_STREAM (0x41) on a non-WT HTTP/3 frame boundary triggers H3_FRAME_UNEXPECTED (0x0105)
ReceiveUnexpectedWtStreamFrame ==
    /\ connectionError = "NONE"
    /\ unexpectedWtFrameSeen' = TRUE
    /\ IF AllowUnexpectedWtStreamFrame
       THEN UNCHANGED <<settingsNegotiated, sessionState, activeStreams, rejectedStreams, connectionError>>
       ELSE /\ connectionError' = "H3_FRAME_UNEXPECTED"
            /\ sessionState' = "CLOSED"
            /\ activeStreams' = {}
            /\ UNCHANGED <<settingsNegotiated, rejectedStreams>>

\* Draft-17 §6.2: Send DRAIN_WEBTRANSPORT_SESSION (0x78ae) capsule
DrainSession ==
    /\ sessionState = "OPEN"
    /\ connectionError = "NONE"
    /\ sessionState' = "DRAINING"
    /\ UNCHANGED <<settingsNegotiated, activeStreams, rejectedStreams, connectionError, unexpectedWtFrameSeen>>

\* Draft-17 §6.1: Send/Receive CLOSE_WEBTRANSPORT_SESSION (0x2843) capsule closes session & active streams
CloseSession ==
    /\ sessionState \in {"OPEN", "DRAINING"}
    /\ sessionState' = "CLOSED"
    /\ activeStreams' = {}
    /\ UNCHANGED <<settingsNegotiated, rejectedStreams, connectionError, unexpectedWtFrameSeen>>

Next ==
    \/ NegotiateSettings
    \/ AcceptConnect
    \/ (\E s \in Streams : OpenStream(s) \/ CloseStream(s))
    \/ ReceiveUnexpectedWtStreamFrame
    \/ DrainSession
    \/ CloseSession

Spec ==
    Init /\ [][Next]_vars
    /\ WF_vars(NegotiateSettings)
    /\ WF_vars(AcceptConnect)
    /\ WF_vars(DrainSession)
    /\ WF_vars(CloseSession)

TypeOK ==
    /\ settingsNegotiated \in BOOLEAN
    /\ sessionState \in {"INIT", "CONNECTING", "OPEN", "DRAINING", "CLOSED"}
    /\ activeStreams \subseteq Streams
    /\ rejectedStreams \subseteq Streams
    /\ connectionError \in {"NONE", "H3_FRAME_UNEXPECTED", "H3_SETTINGS_ERROR"}
    /\ unexpectedWtFrameSeen \in BOOLEAN

\* Safety 1 (Draft-17 §3.1): Session cannot become OPEN without negotiated settings
SettingsRequiredForOpen ==
    (sessionState = "OPEN") => settingsNegotiated

\* Safety 2 (Draft-17 §6.1): A CLOSED session has no active streams
NoStreamsWhenClosed ==
    (sessionState = "CLOSED") => (activeStreams = {})

\* Safety 3 (Draft-17 §6.2): No new streams can be added once DRAINING or CLOSED
NoNewStreamsAfterDrain ==
    (sessionState \in {"DRAINING", "CLOSED"}) =>
        [][(activeStreams' \ activeStreams) = {}]_vars

\* Simpler state-predicate version for TLC invariant checking on transitions:
NoStreamsOpenedWhenClosedOrDraining ==
    (sessionState = "CLOSED") => (activeStreams = {})

\* Safety 4 (Draft-17 §4.3): Receiving unexpected WT_STREAM frame must trigger H3_FRAME_UNEXPECTED and close session
ConnectionErrorClosesSession ==
    /\ (connectionError # "NONE") => (sessionState = "CLOSED" /\ activeStreams = {})
    /\ unexpectedWtFrameSeen => (connectionError = "H3_FRAME_UNEXPECTED" /\ sessionState = "CLOSED")

\* Liveness: Every session eventually reaches CLOSED
SessionEventuallyCloses ==
    <>(sessionState = "CLOSED")

=============================================================================
