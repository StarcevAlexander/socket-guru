use serde_json::{Value, json};
use socket_guru::{Server, SocketId};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[test]
fn connection_handler_runs_and_tracks_sockets() {
    let server = Server::new();
    let counter = Arc::new(AtomicUsize::new(0));
    let counter_for_handler = Arc::clone(&counter);
    server.of("/").on_connection(move |_socket| {
        counter_for_handler.fetch_add(1, Ordering::SeqCst);
    });
    let first = server.connect();
    let second = server.connect();
    assert_eq!(counter.load(Ordering::SeqCst), 2);
    assert_eq!(server.sockets(), vec![SocketId(1), SocketId(2)]);
    assert_eq!(first.id(), SocketId(1));
    assert_eq!(second.id(), SocketId(2));
}

#[test]
fn client_emit_reaches_server_subscription() {
    let server = Server::new();
    let link = server.connect();
    let inbox = Arc::new(Mutex::new(Vec::<Value>::new()));
    let inbox_for_handler = Arc::clone(&inbox);
    let socket = server.fetch_socket(SocketId(1)).unwrap();
    socket.on("chat", move |payload| {
        inbox_for_handler.lock().unwrap().push(payload.clone());
    });
    link.emit("chat", json!({"msg": "hi"}));
    assert_eq!(inbox.lock().unwrap().as_slice(), [json!({"msg": "hi"})]);
}

#[test]
fn server_emit_reaches_client_subscription() {
    let server = Server::new();
    let link = server.connect();
    let inbox = Arc::new(Mutex::new(Vec::<Value>::new()));
    let inbox_for_handler = Arc::clone(&inbox);
    link.on("push", move |payload| {
        inbox_for_handler.lock().unwrap().push(payload.clone());
    });
    let socket = server.fetch_socket(SocketId(1)).unwrap();
    socket.emit("push", json!("ping"));
    assert_eq!(inbox.lock().unwrap().as_slice(), [json!("ping")]);
}

#[test]
fn broadcast_excludes_sender_via_except() {
    let server = Server::new();
    let link_a = server.connect();
    let link_b = server.connect();
    let got_b = Arc::new(AtomicUsize::new(0));
    let got_a = Arc::new(AtomicUsize::new(0));

    let got_b_handler = Arc::clone(&got_b);
    link_b.on("notice", move |_payload| {
        got_b_handler.fetch_add(1, Ordering::SeqCst);
    });
    let got_a_handler = Arc::clone(&got_a);
    link_a.on("notice", move |_payload| {
        got_a_handler.fetch_add(1, Ordering::SeqCst);
    });

    server.except(SocketId(1)).emit("notice", json!("hello"));
    assert_eq!(got_b.load(Ordering::SeqCst), 1);
    assert_eq!(got_a.load(Ordering::SeqCst), 0);
}

#[test]
fn rooms_join_to_emit_and_leave() {
    let server = Server::new();
    let link_a = server.connect();
    let link_b = server.connect();
    let socket_a = server.fetch_socket(SocketId(1)).unwrap();
    let socket_b = server.fetch_socket(SocketId(2)).unwrap();

    socket_a.join("players");
    socket_b.join("players");
    assert_eq!(server.sockets_in("players"), vec![SocketId(1), SocketId(2)]);
    assert_eq!(socket_a.rooms(), vec!["players"]);

    let got_b = Arc::new(AtomicUsize::new(0));
    let got_b_handler = Arc::clone(&got_b);
    link_b.on("move", move |_payload| {
        got_b_handler.fetch_add(1, Ordering::SeqCst);
    });
    let got_a = Arc::new(AtomicUsize::new(0));
    let got_a_handler = Arc::clone(&got_a);
    link_a.on("move", move |_payload| {
        got_a_handler.fetch_add(1, Ordering::SeqCst);
    });

    server.of("/").to("players").emit("move", json!({"x": 1}));
    assert_eq!(got_a.load(Ordering::SeqCst), 1);
    assert_eq!(got_b.load(Ordering::SeqCst), 1);

    socket_a.leave("players");
    server.of("/").to("players").emit("move", json!({"x": 2}));
    assert_eq!(got_a.load(Ordering::SeqCst), 1);
    assert_eq!(got_b.load(Ordering::SeqCst), 2);
    assert_eq!(server.sockets_in("players"), vec![SocketId(2)]);
}

#[test]
fn namespaces_are_isolated() {
    let server = Server::new();
    let admin = server.of("/admin");
    let public = server.of("/");
    assert_eq!(admin.path(), "/admin");
    assert_eq!(public.path(), "/");

    let admin_link = admin.connect();
    let public_link = public.connect();

    let admin_sockets = admin.sockets();
    let public_sockets = public.sockets();
    assert_eq!(admin_sockets, vec![SocketId(1)]);
    assert_eq!(public_sockets, vec![SocketId(1)]);

    let seen = Arc::new(AtomicUsize::new(0));
    let seen_handler = Arc::clone(&seen);
    admin_link.on("chat", move |_payload| {
        seen_handler.fetch_add(1, Ordering::SeqCst);
    });
    let public_seen = Arc::new(AtomicUsize::new(0));
    let public_seen_handler = Arc::clone(&public_seen);
    public_link.on("chat", move |_payload| {
        public_seen_handler.fetch_add(1, Ordering::SeqCst);
    });

    let public_socket = public.fetch_socket(SocketId(1)).unwrap();
    public_socket.emit("chat", json!("wrong channel"));
    assert_eq!(seen.load(Ordering::SeqCst), 0);
    assert_eq!(public_seen.load(Ordering::SeqCst), 1);

    let admin_socket = admin.fetch_socket(SocketId(1)).unwrap();
    admin_socket.emit("chat", json!("right channel"));
    assert_eq!(seen.load(Ordering::SeqCst), 1);
    assert_eq!(public_seen.load(Ordering::SeqCst), 1);
}

#[test]
fn ack_roundtrip_and_timeout() {
    let server = Server::new();
    let link = server.connect();
    let socket = server.fetch_socket(SocketId(1)).unwrap();
    socket.on_with_ack("whoami", |_payload, ack| {
        ack.deliver(json!({"id": 1}));
    });
    let reply = link.emit_with_ack("whoami", json!(null));
    assert_eq!(reply.wait(Duration::from_secs(1)), Ok(json!({"id": 1})));

    let silent = link.emit_with_ack("nobody", json!(null));
    assert_eq!(
        silent.wait(Duration::from_millis(20)),
        Err(socket_guru::AckTimeout)
    );
}

#[test]
fn on_any_sees_all_client_events() {
    let server = Server::new();
    let link = server.connect();
    let log = Arc::new(Mutex::new(Vec::<String>::new()));
    let log_for_handler = Arc::clone(&log);
    let socket = server.fetch_socket(SocketId(1)).unwrap();
    socket.on_any(move |event, _payload| {
        log_for_handler.lock().unwrap().push(event.to_string());
    });
    link.emit("a", json!(1));
    link.emit("b", json!(2));
    assert_eq!(log.lock().unwrap().as_slice(), ["a", "b"]);
}

#[test]
fn disconnect_runs_handlers_and_cleans_rooms() {
    let server = Server::new();
    let ns = server.of("/");
    let gone = Arc::new(AtomicUsize::new(0));
    let gone_handler = Arc::clone(&gone);
    ns.on_disconnection(move |_socket| {
        gone_handler.fetch_add(1, Ordering::SeqCst);
    });
    let link = ns.connect();
    let socket = ns.fetch_socket(SocketId(1)).unwrap();
    socket.join("lobby");
    assert_eq!(ns.sockets_in("lobby"), vec![SocketId(1)]);

    ns.disconnect(SocketId(1));
    assert_eq!(gone.load(Ordering::SeqCst), 1);
    assert!(ns.sockets().is_empty());
    assert!(ns.sockets_in("lobby").is_empty());
    let _ = link;
}

#[test]
fn emitter_to_is_chainable_and_empty_room_is_noop() {
    let server = Server::new();
    let link = server.connect();
    let seen = Arc::new(AtomicUsize::new(0));
    let seen_handler = Arc::clone(&seen);
    link.on("x", move |_payload| {
        seen_handler.fetch_add(1, Ordering::SeqCst);
    });
    server.of("/").to("ghosts").to("bunker").emit("x", json!(1));
    assert_eq!(seen.load(Ordering::SeqCst), 0);

    let socket = server.fetch_socket(SocketId(1)).unwrap();
    socket.join("players");
    server
        .of("/")
        .to("ghosts")
        .to("players")
        .emit("x", json!(1));
    assert_eq!(seen.load(Ordering::SeqCst), 1);
}
