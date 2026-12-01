pub mod server;
pub mod socket;

pub use server::{Emitter, EmitterTargets, NamespaceRef, Server};
pub use socket::{
    AckHandle, AckSender, AckTimeout, AnyHandler, ClientLink, Handler, Socket, SocketId,
};

pub type Value = serde_json::Value;
