use crate::socket::{AckHandle, ClientLink, Socket, SocketId};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

/// Called with each newly connected socket.
pub type ConnectionHandler = Arc<dyn Fn(&Arc<Socket>) + Send + Sync>;
/// Called with each disconnected socket.
pub type DisconnectionHandler = Arc<dyn Fn(&Arc<Socket>) + Send + Sync>;

/// Shared room membership map.
pub type RoomRegistry = Arc<Mutex<BTreeMap<String, BTreeSet<SocketId>>>>;

/// A namespace: sockets, rooms and connection hooks.
pub struct Namespace {
    /// The namespace path, e.g. the root slash.
    pub path: String,
    sockets: BTreeMap<SocketId, Arc<Socket>>,
    rooms: RoomRegistry,
    next_id: u64,
    connection_handlers: Vec<ConnectionHandler>,
    disconnection_handlers: Vec<DisconnectionHandler>,
}

/// The socket server: root namespace plus named namespaces.
pub struct Server {
    root: Arc<Mutex<Namespace>>,
    namespaces: Arc<Mutex<BTreeMap<String, Arc<Mutex<Namespace>>>>>,
}

/// Handle to one namespace for registration and emitting.
pub struct NamespaceRef {
    namespace: Arc<Mutex<Namespace>>,
}

impl Server {
    /// Server with only the root namespace.
    pub fn new() -> Self {
        Server {
            root: Arc::new(Mutex::new(Namespace::new("/"))),
            namespaces: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    /// Handle for the namespace at `path`, created on demand.
    pub fn of(&self, path: &str) -> NamespaceRef {
        let path = normalize(path);
        if path == "/" {
            return NamespaceRef {
                namespace: Arc::clone(&self.root),
            };
        }
        let mut namespaces = self.namespaces.lock().unwrap();
        let namespace = namespaces
            .entry(path.clone())
            .or_insert_with(|| Arc::new(Mutex::new(Namespace::new(&path))))
            .clone();
        NamespaceRef { namespace }
    }

    /// Connects a new socket to the root namespace.
    /// Connects a socket to this namespace.
    pub fn connect(&self) -> ClientLink {
        self.of("/").connect()
    }

    /// All connected socket ids on the root namespace.
    /// Connected socket ids.
    pub fn sockets(&self) -> Vec<SocketId> {
        self.of("/").sockets()
    }

    /// The socket by id.
    /// The socket by id.
    pub fn fetch_socket(&self, id: SocketId) -> Option<Arc<Socket>> {
        self.of("/").fetch_socket(id)
    }

    /// Socket ids currently in the room.
    /// Socket ids in the room.
    pub fn sockets_in(&self, room: &str) -> Vec<SocketId> {
        self.of("/").sockets_in(room)
    }

    /// Drops the socket and fires disconnection hooks.
    /// Disconnects a socket from this namespace.
    pub fn disconnect(&self, id: SocketId) {
        self.of("/").disconnect(id);
    }

    /// Broadcasts to every socket on the root namespace.
    /// Broadcasts to the namespace.
    /// Delivers the event to all targets.
    pub fn emit(&self, event: &str, payload: Value) {
        self.of("/").emit(event, payload);
    }

    /// Targeted emitter scoped to a room.
    /// Targeted emitter scoped to a room.
    pub fn to(&self, room: &str) -> Emitter {
        self.of("/").to(room)
    }

    /// Broadcast emitter excluding one socket.
    /// Broadcast emitter excluding one socket.
    pub fn except(&self, id: SocketId) -> Emitter {
        self.of("/").except(id)
    }
}

impl Default for Server {
    fn default() -> Self {
        Self::new()
    }
}

impl Namespace {
    fn new(path: &str) -> Self {
        Namespace {
            path: path.to_string(),
            sockets: BTreeMap::new(),
            rooms: Arc::new(Mutex::new(BTreeMap::new())),
            next_id: 0,
            connection_handlers: Vec::new(),
            disconnection_handlers: Vec::new(),
        }
    }
}

impl NamespaceRef {
    /// The namespace path.
    pub fn path(&self) -> String {
        self.namespace.lock().unwrap().path.clone()
    }

    /// Registers a connection hook.
    pub fn on_connection<F>(&self, handler: F)
    where
        F: Fn(&Arc<Socket>) + Send + Sync + 'static,
    {
        self.namespace
            .lock()
            .unwrap()
            .connection_handlers
            .push(Arc::new(handler));
    }

    /// Registers a disconnection hook.
    pub fn on_disconnection<F>(&self, handler: F)
    where
        F: Fn(&Arc<Socket>) + Send + Sync + 'static,
    {
        self.namespace
            .lock()
            .unwrap()
            .disconnection_handlers
            .push(Arc::new(handler));
    }

    /// Connects a socket to this namespace.
    pub fn connect(&self) -> ClientLink {
        let socket = {
            let mut namespace = self.namespace.lock().unwrap();
            namespace.next_id += 1;
            let id = SocketId(namespace.next_id);
            let rooms = Arc::clone(&namespace.rooms);
            let socket = Socket::new(id, namespace.path.clone(), rooms);
            namespace.sockets.insert(id, Arc::clone(&socket));
            socket
        };
        let link = ClientLink::new(Arc::clone(&socket));
        let handlers = {
            let namespace = self.namespace.lock().unwrap();
            namespace.connection_handlers.clone()
        };
        for handler in handlers {
            handler(&socket);
        }
        link
    }

    /// Disconnects a socket from this namespace.
    pub fn disconnect(&self, id: SocketId) {
        let socket = {
            let mut namespace = self.namespace.lock().unwrap();
            namespace.sockets.remove(&id)
        };
        if let Some(socket) = socket {
            {
                let namespace = self.namespace.lock().unwrap();
                for members in namespace.rooms.lock().unwrap().values_mut() {
                    members.remove(&id);
                }
            }
            let handlers = {
                let namespace = self.namespace.lock().unwrap();
                namespace.disconnection_handlers.clone()
            };
            for handler in handlers {
                handler(&socket);
            }
        }
    }

    /// Connected socket ids.
    pub fn sockets(&self) -> Vec<SocketId> {
        self.namespace
            .lock()
            .unwrap()
            .sockets
            .keys()
            .copied()
            .collect()
    }

    /// The socket by id.
    pub fn fetch_socket(&self, id: SocketId) -> Option<Arc<Socket>> {
        self.namespace.lock().unwrap().sockets.get(&id).cloned()
    }

    /// Socket ids in the room.
    pub fn sockets_in(&self, room: &str) -> Vec<SocketId> {
        let namespace = self.namespace.lock().unwrap();
        let rooms = namespace.rooms.lock().unwrap();
        rooms
            .get(room)
            .map(|members| {
                members
                    .iter()
                    .filter(|id| namespace.sockets.contains_key(id))
                    .copied()
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Broadcasts to the namespace.
    pub fn emit(&self, event: &str, payload: Value) {
        let sockets = self.all_sockets();
        for socket in sockets {
            socket.dispatch_from_server(event, &payload, None);
        }
    }

    /// Broadcasts expecting the first target to acknowledge.
    /// Delivers expecting the first target to acknowledge.
    pub fn emit_with_ack(&self, event: &str, payload: Value) -> AckHandle {
        let (sender, handle) = AckHandle::pair();
        if let Some(socket) = self.all_sockets().first() {
            socket.dispatch_from_server(event, &payload, Some(sender));
        }
        handle
    }

    /// Targeted emitter scoped to a room.
    pub fn to(&self, room: &str) -> Emitter {
        Emitter {
            namespace: Arc::clone(&self.namespace),
            targets: EmitterTargets::Rooms(vec![room.to_string()]),
            exclusions: BTreeSet::new(),
        }
    }

    /// Broadcast emitter excluding one socket.
    pub fn except(&self, id: SocketId) -> Emitter {
        Emitter {
            namespace: Arc::clone(&self.namespace),
            targets: EmitterTargets::All,
            exclusions: BTreeSet::from([id]),
        }
    }

    fn all_sockets(&self) -> Vec<Arc<Socket>> {
        self.namespace
            .lock()
            .unwrap()
            .sockets
            .values()
            .cloned()
            .collect()
    }
}

/// Who a broadcast reaches.
pub enum EmitterTargets {
    /// Every socket in the namespace.
    All,
    /// Only sockets in the listed rooms.
    Rooms(Vec<String>),
}

/// Chained broadcast: target rooms plus exclusions, then emit.
pub struct Emitter {
    namespace: Arc<Mutex<Namespace>>,
    targets: EmitterTargets,
    exclusions: BTreeSet<SocketId>,
}

impl Emitter {
    /// Narrows the broadcast to an additional room.
    pub fn to(mut self, room: &str) -> Self {
        let next_rooms = match &self.targets {
            EmitterTargets::All => vec![room.to_string()],
            EmitterTargets::Rooms(rooms) => {
                let mut rooms = rooms.clone();
                rooms.push(room.to_string());
                rooms
            }
        };
        self.targets = EmitterTargets::Rooms(next_rooms);
        self
    }

    /// Excludes a socket from the broadcast.
    pub fn except(mut self, id: SocketId) -> Self {
        self.exclusions.insert(id);
        self
    }

    /// Broadcasts to the namespace.
    pub fn emit(&self, event: &str, payload: Value) {
        for socket in self.resolve_targets() {
            socket.dispatch_from_server(event, &payload, None);
        }
    }

    /// Delivers expecting the first target to acknowledge.
    pub fn emit_with_ack(&self, event: &str, payload: Value) -> AckHandle {
        let (sender, handle) = AckHandle::pair();
        if let Some(socket) = self.resolve_targets().first() {
            socket.dispatch_from_server(event, &payload, Some(sender));
        }
        handle
    }

    fn resolve_targets(&self) -> Vec<Arc<Socket>> {
        let namespace = self.namespace.lock().unwrap();
        let mut ids: BTreeSet<SocketId> = match &self.targets {
            EmitterTargets::All => namespace.sockets.keys().copied().collect(),
            EmitterTargets::Rooms(rooms) => {
                let registry = namespace.rooms.lock().unwrap();
                rooms
                    .iter()
                    .filter_map(|room| registry.get(room))
                    .flatten()
                    .copied()
                    .collect()
            }
        };
        for excluded in &self.exclusions {
            ids.remove(excluded);
        }
        ids.into_iter()
            .filter_map(|id| namespace.sockets.get(&id).cloned())
            .collect()
    }
}

fn normalize(path: &str) -> String {
    if path.is_empty() {
        String::from("/")
    } else if path.starts_with('/') {
        path.to_string()
    } else {
        format!("/{path}")
    }
}
