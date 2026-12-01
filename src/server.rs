use crate::socket::{AckHandle, ClientLink, Socket, SocketId};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

pub type ConnectionHandler = Arc<dyn Fn(&Arc<Socket>) + Send + Sync>;
pub type DisconnectionHandler = Arc<dyn Fn(&Arc<Socket>) + Send + Sync>;

pub type RoomRegistry = Arc<Mutex<BTreeMap<String, BTreeSet<SocketId>>>>;

pub struct Namespace {
    pub path: String,
    sockets: BTreeMap<SocketId, Arc<Socket>>,
    rooms: RoomRegistry,
    next_id: u64,
    connection_handlers: Vec<ConnectionHandler>,
    disconnection_handlers: Vec<DisconnectionHandler>,
}

pub struct Server {
    root: Arc<Mutex<Namespace>>,
    namespaces: Arc<Mutex<BTreeMap<String, Arc<Mutex<Namespace>>>>>,
}

pub struct NamespaceRef {
    namespace: Arc<Mutex<Namespace>>,
}

impl Server {
    pub fn new() -> Self {
        Server {
            root: Arc::new(Mutex::new(Namespace::new("/"))),
            namespaces: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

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

    pub fn connect(&self) -> ClientLink {
        self.of("/").connect()
    }

    pub fn sockets(&self) -> Vec<SocketId> {
        self.of("/").sockets()
    }

    pub fn fetch_socket(&self, id: SocketId) -> Option<Arc<Socket>> {
        self.of("/").fetch_socket(id)
    }

    pub fn sockets_in(&self, room: &str) -> Vec<SocketId> {
        self.of("/").sockets_in(room)
    }

    pub fn disconnect(&self, id: SocketId) {
        self.of("/").disconnect(id);
    }

    pub fn emit(&self, event: &str, payload: Value) {
        self.of("/").emit(event, payload);
    }

    pub fn to(&self, room: &str) -> Emitter {
        self.of("/").to(room)
    }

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
    pub fn path(&self) -> String {
        self.namespace.lock().unwrap().path.clone()
    }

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

    pub fn sockets(&self) -> Vec<SocketId> {
        self.namespace
            .lock()
            .unwrap()
            .sockets
            .keys()
            .copied()
            .collect()
    }

    pub fn fetch_socket(&self, id: SocketId) -> Option<Arc<Socket>> {
        self.namespace.lock().unwrap().sockets.get(&id).cloned()
    }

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

    pub fn emit(&self, event: &str, payload: Value) {
        let sockets = self.all_sockets();
        for socket in sockets {
            socket.dispatch_from_server(event, &payload, None);
        }
    }

    pub fn emit_with_ack(&self, event: &str, payload: Value) -> AckHandle {
        let (sender, handle) = AckHandle::pair();
        if let Some(socket) = self.all_sockets().first() {
            socket.dispatch_from_server(event, &payload, Some(sender));
        }
        handle
    }

    pub fn to(&self, room: &str) -> Emitter {
        Emitter {
            namespace: Arc::clone(&self.namespace),
            targets: EmitterTargets::Rooms(vec![room.to_string()]),
            exclusions: BTreeSet::new(),
        }
    }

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

pub enum EmitterTargets {
    All,
    Rooms(Vec<String>),
}

pub struct Emitter {
    namespace: Arc<Mutex<Namespace>>,
    targets: EmitterTargets,
    exclusions: BTreeSet<SocketId>,
}

impl Emitter {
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

    pub fn except(mut self, id: SocketId) -> Self {
        self.exclusions.insert(id);
        self
    }

    pub fn emit(&self, event: &str, payload: Value) {
        for socket in self.resolve_targets() {
            socket.dispatch_from_server(event, &payload, None);
        }
    }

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
