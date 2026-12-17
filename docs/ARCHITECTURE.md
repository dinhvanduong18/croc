# Croc Network Architecture

## Goal

Croc is a peer-to-peer file transfer protocol with a relay fallback. The relay
is not the owner of the transfer and must never be required to decrypt file
content.

## Connection model

```text
sender/receiver
      |
      | 1. rendezvous + PAKE-authenticated control channel
      v
  relay room
      |
      +--> direct peer path (preferred)
      |
      +--> encrypted relay path (fallback)
```

The protocol has three separate responsibilities:

1. **Rendezvous** pairs two peers that know the same invitation.
2. **Transport negotiation** tries a direct path and selects a fallback when
   NAT, firewall, or network policy prevents it.
3. **Transfer** moves encrypted, resumable bundles over the selected path.

Keeping these responsibilities separate is important: a relay may forward
opaque bytes, but it must not become an application-level file server.

## Transport states

Implementations should expose the current state in logs and diagnostics:

```text
DISCOVERING -> CONTROL_CONNECTED -> PAKE_AUTHENTICATED
     -> DIRECT_PROBING -> DIRECT_CONNECTED
     -> RELAY_CONNECTED -> TRANSFERRING -> RESUMING -> COMPLETE
```

`DIRECT_PROBING` may race IPv6, IPv4, and the available UDP/QUIC or WebRTC
path. A relay connection should be kept as a short-lived standby during a
transfer when the cost is acceptable, so reconnects do not require a new
rendezvous.

## Relay invariants

- Relay rooms are ephemeral and contain at most two participants.
- Relay authentication and peer PAKE authentication are different concerns.
- The relay forwards bytes and metadata needed for routing only; it does not
  persist payloads.
- Every untrusted frame is length-limited before allocation.
- Room, source, handshake, bandwidth, and transfer lifetime limits are
  enforced independently.
- A relay failure must result in a resumable transfer error, not silent data
  loss.

## Scaling model

The current relay room state is process-local. A multi-instance deployment
must therefore route both participants to the same relay instance. The first
recommended deployment model is a signed relay directory plus deterministic
relay selection. A future signaling service may assign a relay explicitly.

The data path should remain sticky and should not depend on a database or
cache round trip for every transferred chunk.

## Browser transport

The browser client can use WebSocket to reach a relay. Browser-to-browser P2P
requires a separate WebRTC DataChannel path, with the existing relay used for
signaling and fallback. The UI and documentation must distinguish these paths
so that “P2P” does not imply a direct browser path when WebSocket relay is
being used.
