# Relay v2 session dispatcher design

Status: accepted design; implementation pending.

## Scope

This document defines the first multiplexed client-side Relay v2 connection layer. It does not define the server implementation, rendezvous, persistent mailboxes, transparent reconnect, or changes to Bramble's plugin registration.

A single authenticated TLS connection carries multiple independent Bramble duplex sessions. Loss of that TLS connection terminates every session carried by it. There is no transparent session resumption or retransmission in this version.

## Wire and handshake invariants

- A session ID is 16 cryptographically random bytes and is unique within a connection.
- Each direction has its own frame sequence, beginning at zero. The sequence covers every frame type, including OPEN, DATA, ACK, CLOSE and RESET.
- A locally initiated session sends OPEN(sequence 0) containing its initial absolute receive-window limit.
- The remote endpoint accepts the session and sends ACK(sequence 0) containing its initial absolute receive-window limit.
- An inbound OPEN(sequence 0) creates an accepted session. The local endpoint replies with ACK(sequence 0) containing its receive-window limit.
- DATA is not sent until the peer's initial window is known.
- ACK payloads are monotonically increasing absolute byte offsets. They acknowledge bytes consumed by the remote Bramble input stream, not merely received by the relay server.
- DATA byte offsets are cumulative per direction and independent of frame sequence numbers.
- Duplicate frames below the next expected sequence are discarded. A forward gap is a session protocol error.
- CLOSE is a directional half-close. It does not close the opposite direction.
- RESET terminates one session.
- A malformed frame header, invalid framing, or EOF in the middle of a frame is a connection-level failure. A session-scoped protocol violation resets only that session when its identity and sequence state are trustworthy.
- Unknown non-OPEN session IDs are ignored. The client does not send speculative RESET frames for unknown IDs because it cannot know the peer's expected outgoing sequence and must avoid amplification.
- A repeated OPEN for an existing session is processed by that session's sequence validator; an actual session-ID collision or conflicting OPEN is a protocol failure.

## Components and ownership

### RelayConnectionReader

- The only reader of the TLS input stream.
- Reads complete frames using RelayFrameCodec.
- Routes each frame to RelaySessionDispatcher.
- Never waits for a Bramble consumer or for an individual session's output window.
- A malformed connection frame fails the parent connection and all its sessions.

### RelayConnectionWriter

- The only writer of the TLS output stream.
- Serializes every frame; no session writes directly to TLS.
- Uses bounded per-session DATA queues and a bounded control-frame queue.
- Gives control frames priority, with a fairness policy so DATA cannot starve.
- Uses round-robin scheduling among sessions with available peer credit.
- Reserves flow-control credit when a DATA frame is selected for transmission, not when it is first enqueued.
- Batches frames and flushes once per batch.
- A TLS write/flush failure fails the parent connection and all sessions.
- Does not hold a session lock while performing blocking TLS I/O.

#### Writer ordering and sequence ownership

- The writer is the sole owner of each session's outbound frame sequence counter. Producers enqueue frame intents, not pre-numbered wire frames.
- Each session has a priority control lane for OPEN, ACK and RESET, plus an ordered data lane containing DATA and CLOSE. This permits control progress without allowing CLOSE to overtake earlier DATA.
- Sequence numbers are assigned only when the writer selects an intent for transmission. Thus a priority control frame cannot create a sequence gap by overtaking queued DATA.
- OPEN is the first outbound frame for a locally initiated session. DATA remains ineligible until the peer's initial ACK/window has been processed.
- ACK updates may be coalesced only while still queued and not selected for writing. The newest absolute receive limit must be retained.
- RESET terminates the session; queued DATA/CLOSE intents for that session are discarded. The writer must not emit later frames for a reset session.
- Control traffic is bounded independently from DATA. A control burst limit forces the scheduler to send eligible DATA before selecting more controls, preventing DATA starvation.
- CLOSE is an ordered terminal marker in the data lane: it is emitted only after all earlier DATA intents for that direction.
- Flow-control credit is reserved immediately before selecting a DATA intent for the wire. If credit is unavailable, that session is skipped without blocking other sessions.
- The writer removes an intent from queues and releases queue-budget accounting only as part of a defined selection/write transition; write failure is connection-fatal, so a partially emitted frame is never retried on the same TLS stream.

### RelaySessionDispatcher

- Owns the session-ID-to-session map for one TLS connection.
- Creates locally initiated and remotely initiated sessions.
- Validates the first frame and routes subsequent frames.
- Rejects new sessions after shutdown and enforces a maximum active-session count.
- Coordinates parent-connection failure and deterministic session cleanup.
- Does not expose TLS streams to session objects.

### RelaySession

- Owns independent inbound and outbound sequence state.
- Owns one RelaySessionFlowControl instance.
- Owns bounded inbound and outbound queues.
- Exposes byte-oriented InputStream and OutputStream adapters to Bramble.
- InputStream reads consume queued bytes and advance the advertised receive window.
- OutputStream writes block only when that session's bounded queue or peer flow-control window is exhausted; they do not block the shared reader.
- Maintains independent local-output-closed, remote-output-closed, reset and failed states.
- Releases queue memory and wakes blocked readers/writers on close, reset or parent failure.

## Backpressure and memory bounds

- The receive window is no larger than the maximum inbound session queue capacity.
- A DATA frame is checked against the receive window before it is enqueued.
- Because the peer cannot exceed the advertised byte window, a compliant sender cannot force unbounded inbound buffering.
- The outbound application queue is separately bounded. Bramble's writer blocks when that queue is full.
- The connection has a global queued-byte budget and a maximum number of active sessions.
- Control frames have a separate bounded budget. ACK updates may be coalesced by session to the newest absolute receive limit.
- The shared reader never blocks waiting for a full per-session queue. A peer that violates the advertised window is reset.
- The writer scheduler skips sessions with no peer credit and continues serving other eligible sessions.

## Acknowledgement and delivery semantics

There is one end-to-end ACK meaning in v2: the peer has consumed the acknowledged number of bytes from its Bramble-facing input stream. The relay server's receipt or persistence is not an end-to-end ACK and is not represented by this frame.

The relay server may forward opaque frames but must not acknowledge application delivery on behalf of the remote endpoint.

## Failure and lifecycle

- Session-level errors enqueue RESET and clean up only that session.
- Parent TLS failure closes the dispatcher and fails all sessions.
- Local OutputStream.close() queues CLOSE after all previously queued DATA for that direction.
- Remote CLOSE causes EOF after already queued inbound DATA is consumed.
- A session is removed only after both directions are closed, or after RESET/failure.
- Cleanup is idempotent and wakes every blocked reader/writer.
- No transparent reconnect, replay, or resume is attempted. A fresh Bramble connection must be established after parent failure.

## Concurrency model

- One dedicated reader loop per TLS connection.
- One dedicated writer loop per TLS connection.
- Session stream operations may be called by Bramble threads.
- Session state transitions are synchronized at session scope.
- Dispatcher map operations are synchronized separately from session operations.
- No callback into Bramble and no blocking TLS I/O occurs while holding the dispatcher map lock.
- Lock ordering must be documented and tested; the preferred rule is to avoid nested dispatcher/session locks entirely.

## Required tests

1. Multiple interleaved sessions share one encoded input/output connection.
2. Independent sequence spaces for each session and direction.
3. Local OPEN/remote ACK and remote OPEN/local ACK handshakes.
4. DATA is held until the initial peer window arrives.
5. ACK advances credit only monotonically and only after application consumption.
6. A full or stalled session does not block another session.
7. Inbound and outbound queue limits are enforced.
8. ACK coalescing does not lose the latest advertised window.
9. CLOSE half-closes only one direction and preserves queued bytes.
10. RESET cleans up one session only.
11. Parent TLS failure wakes and fails every session.
12. Malformed framing fails the parent connection.
13. Duplicate and gap handling is scoped correctly.
14. Session removal is idempotent and releases queue memory.
15. Writer serializes concurrent producers without interleaved frame bytes.

## Explicit non-goals

- Transparent reconnect or retransmission.
- Relay-side persistent mailbox or store-and-forward guarantees.
- Rendezvous alias protocol.
- TLS certificate pinning/rotation policy.
- Stable identity proof-of-possession handshake.
- Android dependency injection or Tor removal.
- VPS deployment or modification.
