#![deny(missing_docs)]

//! Socket.IO-style realtime messaging: namespaces, rooms, event
//! handlers with acknowledgements, broadcast emitters with targets and
//! exclusions, and a client-side link. Zero dependencies.

/// Namespaces, rooms, emitters and the server.
pub mod server;
/// Sockets, handlers, acknowledgements and the client link.
pub mod socket;

pub use server::{Emitter, EmitterTargets, NamespaceRef, Server};
pub use socket::{
    AckHandle, AckSender, AckTimeout, AnyHandler, ClientLink, Handler, Socket, SocketId,
};

/// The payload type: serde_json::Value.
pub type Value = serde_json::Value;
