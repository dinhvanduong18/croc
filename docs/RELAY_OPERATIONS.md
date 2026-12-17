# Relay Operations and Threat Model

## What a relay can and cannot see

A relay can observe connection metadata such as source addresses, timing,
room identifiers, connection duration, and byte counts. End-to-end encryption
protects transfer content, but it does not hide this metadata from the relay.

Operators should therefore:

- publish a retention policy;
- avoid payload logging;
- protect access logs;
- expose aggregate metrics instead of per-transfer content;
- provide a way to remove a relay from the signed directory quickly.

## Required production limits

Configure and monitor all of the following independently:

- incomplete handshakes per source address;
- total incomplete handshakes;
- joins per source and per room;
- waiting rooms and room lifetime;
- maximum transfer lifetime;
- maximum bytes per connection and per relay;
- concurrent rooms and active connections.

When a limit is reached, return a retryable protocol error and emit an
operator-visible metric. Do not leave a peer waiting until a generic socket
timeout.

## Abuse resistance

The relay is exposed to unauthenticated network traffic before a room is
formed. Deploy it behind network-level rate limiting where possible and keep
the application-level admission limits enabled. Fuzz the first-message and
PAKE handshake parsers, especially all length fields and invalid states.

The relay must not provide a generic TCP proxy. It should only connect two
authenticated Croc participants belonging to the same ephemeral room.

## Availability

Recommended health signals:

- TCP listener availability;
- successful protocol ping latency;
- handshake rejection rate;
- active and waiting rooms;
- relay bytes in/out;
- reconnect and resume success rate;
- direct-path success rate versus relay fallback rate.

For multiple relay instances, use deterministic room-to-relay selection or a
signaling service that assigns one relay to both peers. A normal round-robin
load balancer is insufficient because the room map is local to each process.

## Security checklist

- Keep the relay directory signed and verify expiry and signature.
- Version the wire protocol and reject unsupported versions explicitly.
- Bind PAKE-derived keys to the room, role, and protocol purpose.
- Use fresh nonces and reject replayed capability tokens.
- Provide optional human-verifiable key confirmation for high-risk transfers.
- Treat relay passwords as deployment credentials, not as file-transfer keys.
- Test relay behavior when either peer disconnects at every handshake stage.
