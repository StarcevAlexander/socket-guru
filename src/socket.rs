use crate::server::RoomRegistry;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub type Handler = Arc<dyn Fn(&Value) + Send + Sync>;
pub type AckHandler = Arc<dyn Fn(&Value, AckSender) + Send + Sync>;
pub type AnyHandler = Arc<dyn Fn(&str, &Value) + Send + Sync>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct SocketId(pub u64);

impl fmt::Display for SocketId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "socket#{}", self.0)
    }
}

#[derive(Default)]
pub struct SocketState {
    rooms: BTreeSet<String>,
    handlers: BTreeMap<String, Vec<Handler>>,
    ack_handlers: BTreeMap<String, Vec<AckHandler>>,
    client_handlers: BTreeMap<String, Vec<Handler>>,
    client_ack_handlers: BTreeMap<String, Vec<AckHandler>>,
    any_handlers: Vec<AnyHandler>,
}

pub struct Socket {
    pub id: SocketId,
    namespace: String,
    state: Mutex<SocketState>,
    room_registry: RoomRegistry,
}

impl Socket {
    pub(crate) fn new(id: SocketId, namespace: String, room_registry: RoomRegistry) -> Arc<Self> {
        Arc::new(Socket {
            id,
            namespace,
            state: Mutex::new(SocketState::default()),
            room_registry,
        })
    }

    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    pub fn join(&self, room: &str) {
        self.state.lock().unwrap().rooms.insert(room.to_string());
        self.room_registry
            .lock()
            .unwrap()
            .entry(room.to_string())
            .or_default()
            .insert(self.id);
    }

    pub fn leave(&self, room: &str) {
        self.state.lock().unwrap().rooms.remove(room);
        if let Some(members) = self.room_registry.lock().unwrap().get_mut(room) {
            members.remove(&self.id);
            if members.is_empty() {
                self.room_registry.lock().unwrap().remove(room);
            }
        }
    }

    pub fn rooms(&self) -> Vec<String> {
        self.state.lock().unwrap().rooms.iter().cloned().collect()
    }

    pub fn in_room(&self, room: &str) -> bool {
        self.state.lock().unwrap().rooms.contains(room)
    }

    pub fn on<F>(&self, event: &str, handler: F)
    where
        F: Fn(&Value) + Send + Sync + 'static,
    {
        self.state
            .lock()
            .unwrap()
            .handlers
            .entry(event.to_string())
            .or_default()
            .push(Arc::new(handler));
    }

    pub fn on_with_ack<F>(&self, event: &str, handler: F)
    where
        F: Fn(&Value, AckSender) + Send + Sync + 'static,
    {
        self.state
            .lock()
            .unwrap()
            .ack_handlers
            .entry(event.to_string())
            .or_default()
            .push(Arc::new(handler));
    }

    pub fn on_any<F>(&self, handler: F)
    where
        F: Fn(&str, &Value) + Send + Sync + 'static,
    {
        self.state
            .lock()
            .unwrap()
            .any_handlers
            .push(Arc::new(handler));
    }

    pub fn emit(&self, event: &str, payload: Value) {
        self.dispatch_from_server(event, &payload, None);
    }

    pub fn emit_with_ack(&self, event: &str, payload: Value) -> AckHandle {
        let (sender, handle) = AckHandle::pair();
        self.dispatch_from_server(event, &payload, Some(sender));
        handle
    }

    pub(crate) fn dispatch_from_client(
        &self,
        event: &str,
        payload: &Value,
        ack: Option<AckSender>,
    ) {
        let state = self.state.lock().unwrap();
        match ack {
            Some(sender) => {
                if let Some(handlers) = state.ack_handlers.get(event) {
                    for handler in handlers.clone() {
                        handler(payload, sender.clone());
                    }
                }
            }
            None => {
                if let Some(handlers) = state.handlers.get(event) {
                    for handler in handlers.clone() {
                        handler(payload);
                    }
                }
                for handler in state.any_handlers.clone() {
                    handler(event, payload);
                }
            }
        }
    }

    pub(crate) fn dispatch_from_server(
        &self,
        event: &str,
        payload: &Value,
        ack: Option<AckSender>,
    ) {
        let state = self.state.lock().unwrap();
        match ack {
            Some(sender) => {
                if let Some(handlers) = state.client_ack_handlers.get(event) {
                    for handler in handlers.clone() {
                        handler(payload, sender.clone());
                    }
                }
            }
            None => {
                if let Some(handlers) = state.client_handlers.get(event) {
                    for handler in handlers.clone() {
                        handler(payload);
                    }
                }
            }
        }
    }
}

pub struct AckSender {
    sender: Sender<Value>,
}

impl Clone for AckSender {
    fn clone(&self) -> Self {
        AckSender {
            sender: self.sender.clone(),
        }
    }
}

impl AckSender {
    pub fn deliver(self, payload: Value) {
        let _ = self.sender.send(payload);
    }
}

pub struct AckHandle {
    receiver: Receiver<Value>,
}

impl AckHandle {
    pub(crate) fn pair() -> (AckSender, AckHandle) {
        let (sender, receiver) = channel();
        (AckSender { sender }, AckHandle { receiver })
    }

    pub fn wait(&self, timeout: Duration) -> Result<Value, AckTimeout> {
        match self.receiver.recv_timeout(timeout) {
            Ok(value) => Ok(value),
            Err(RecvTimeoutError::Timeout) | Err(RecvTimeoutError::Disconnected) => Err(AckTimeout),
        }
    }

    pub fn wait_forever(&self) -> Option<Value> {
        self.receiver.recv().ok()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AckTimeout;

pub struct ClientLink {
    socket: Arc<Socket>,
}

impl ClientLink {
    pub(crate) fn new(socket: Arc<Socket>) -> Self {
        ClientLink { socket }
    }

    pub fn id(&self) -> SocketId {
        self.socket.id
    }

    pub fn emit(&self, event: &str, payload: Value) {
        self.socket.dispatch_from_client(event, &payload, None);
    }

    pub fn emit_with_ack(&self, event: &str, payload: Value) -> AckHandle {
        let (sender, handle) = AckHandle::pair();
        self.socket
            .dispatch_from_client(event, &payload, Some(sender));
        handle
    }

    pub fn on<F>(&self, event: &str, handler: F)
    where
        F: Fn(&Value) + Send + Sync + 'static,
    {
        self.socket
            .state
            .lock()
            .unwrap()
            .client_handlers
            .entry(event.to_string())
            .or_default()
            .push(Arc::new(handler));
    }

    pub fn on_with_ack<F>(&self, event: &str, handler: F)
    where
        F: Fn(&Value, AckSender) + Send + Sync + 'static,
    {
        self.socket
            .state
            .lock()
            .unwrap()
            .client_ack_handlers
            .entry(event.to_string())
            .or_default()
            .push(Arc::new(handler));
    }
}
