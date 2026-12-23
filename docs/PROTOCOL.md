# Networking, client semantics and concurrency

TCP carries one UTF-8 newline-terminated JSON object per request/connection; the
server returns one object and closes. Maximum frame 4 MiB, keys at most 1024 UTF-8 bytes,
values at most 16 KiB and request IDs at most 128 UTF-8 bytes. A 32-entry worst-case
escaped batch was explicitly tested. Strict integer indexes and terms are nonnegative
64-bit values. Peer requests include the SHA-256 fingerprint of sorted (node ID, host,
port) triples and configured batch size. Peer replies must name the expected member
and fingerprint. This is a misconfiguration check, not cryptographic authentication.
Reject malformed frames, redundant JSON fields, nonfinite numerics and wrong fingerprints.
Excessive JSON nesting that raises RecursionError during decoding is converted to a
validation error instead of stopping the node. This is not general DoS protection.

Peer command envelopes:

```json
{"kind":"vote","cluster":"<config fingerprint>","body":{"term":2,"sender":"n2","last_index":3,"last_term":1}}
{"kind":"append","cluster":"<config fingerprint>","body":{"term":2,"sender":"n2","prev_index":3,"prev_term":1,"entries":[{"term":2,"command":{"op":"noop","key":"","value":null,"request_id":""}}],"leader_commit":3}}
```

Vote response includes term/granted, sender and cluster. Append response includes
term/success/match_index/next_hint, sender and cluster. Success match index is exactly
the transmitted predecessor plus entry count; rejection hints accelerate backtracking.
Empty heartbeats check the predecessor. Older terms are ignored; higher terms cause
durable follower transition. Delayed failures never regress known match indexes.
In the async adapter each peer has at most one in-flight RPC; simulation deliberately
allows multiple delayed and duplicated events.

Client envelope (one logical operation):
```json
{"kind":"client","command":{"op":"put","key":"name","value":"value","request_id":"unique-id"}}
```

Status results: ok with typed operation result; redirect with optional leader ID;
timeout or unavailable means unknown outcome; error signifies malformed input.
The server's internal no-op is not a client operation. Logged read of absent key
returns ok with found false. A duplicate ID with different command returns
ok=false, error=request_id_conflict; identical duplicate returns original result.
A retry uses the same ID and payload, even after a leader change. The client rotates
configured addresses and uses leader hints; no inference of committed state from status.

Diagnostic request: `{"kind":"status"}`. Status fields role, term, leader, commit_index,
last_applied, last_index are local. Status may be stale, including an isolated old
leader. It does not return KV values. The test-only fault control sets blocked peers
for inbound/outbound traffic; enable explicitly and use loopback only.

Network timeouts, bounded readers and a cap of 256 concurrent accepted connections
per node protect basic resources. There is no production rate limiter or auth.
A peer failure doesn't stop other peer tasks. Storage or invariant failure stops
the node fail-closed. JSON operational logs record node ID, role, term and severity,
not KV payloads. The event loop serializes all synchronous core transitions; disk
transactions can delay the loop. This trades throughput for explicit state ownership.
