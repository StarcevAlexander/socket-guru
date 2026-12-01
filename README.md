# socket-guru

**Socket.IO-style realtime event engine for Rust** — server with namespaces, rooms, join/leave, broadcast excluding the sender, per-socket and catch-all subscriptions, ack callbacks with timeouts, connection/disconnection lifecycle and a synchronous in-memory transport. One dependency (`serde_json`).

## Install

```toml
[dependencies]
socket-guru = "0.1"
```

## Usage

```rust
use socket_guru::{Server, SocketId};
use serde_json::json;

let server = Server::new();

server.of("/").on_connection(|socket| {
    socket.join("lobby");
    socket.on(|payload: &_| {
        // handle "chat" payloads registered separately
    });
});
```

```rust
let link = server.connect();          // a client link, SocketId assigned
let socket = server.fetch_socket(SocketId(1)).unwrap();
socket.on("chat", |payload| { /* server-side handler */ });
link.emit("chat", json!({"msg": "hi"}));   // dispatched synchronously
socket.emit("push", json!("hello"));       // server -> client
```

## Rooms and broadcast

```rust
let socket = server.fetch_socket(SocketId(1)).unwrap();
socket.join("players");
server.sockets_in("players");            // member ids
server.of("/").to("players").emit("move", json!({"x": 1}));
server.of("/").except(SocketId(1)).emit("notice", json!("shh"));
```

`Emitter` chains: `.to(room).emit(...)`, `.except(id)`, and `to` on an `All` emitter narrows it to a room.

## Namespaces

`server.of("/admin")` gives an isolated namespace with its own socket table, rooms, and handlers.

## Acknowledgements

```rust
socket.on_with_ack("whoami", |_payload, ack| ack.deliver(json!({"id": 1})));
let reply = link.emit_with_ack("whoami", json!(null));
let value = reply.wait(std::time::Duration::from_secs(1)); // Ok(Value) or Err(AckTimeout)
```

Acks work both directions: the server can `emit_with_ack` into client-side `on_with_ack` handlers.

## Lifecycle

`on_connection` runs synchronously inside `connect()`; `disconnect(id)` removes the socket, cleans room membership, and runs `on_disconnection` handlers.

## Transport notes

Dispatch is synchronous and in-memory: `emit` runs handlers before returning, which keeps tests and games deterministic. Wire it to a real transport by forwarding events through `ClientLink::emit` / `Socket::emit`.

## What is verified

Integration tests cover connection bookkeeping, both dispatch directions, broadcast exclusions, rooms (join/leave/emit), namespace isolation, ack round-trip plus timeout, `on_any` catch-all, disconnect cleanup and chained room emitters.
