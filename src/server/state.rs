//! Shared state for connected chat clients.
//!
//! A single [`ServerState`] is shared across connection tasks. Client IDs are
//! generated atomically, while the active-client registry is protected by a
//! read-write lock so counts and registrations can be accessed concurrently.

use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{
        RwLock,
        atomic::{AtomicU64, Ordering},
    },
};

/// Unique identifier assigned to a client for one server run.
///
/// IDs start at `1` and increase for each accepted client registration.
pub(super) type ClientId = u64;

/// Metadata retained by the server while a client is connected.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct ClientInfo {
    /// Server-assigned username for the client.
    pub(super) username: String,
    /// Remote socket address of the client connection.
    pub(super) address: SocketAddr,
}

/// Thread-safe registry and ID generator shared by server tasks.
pub(super) struct ServerState {
    /// Active client metadata, keyed by each client's unique ID.
    clients: RwLock<HashMap<ClientId, ClientInfo>>,
    /// Next client ID to assign.
    next_id: AtomicU64,
}

impl ServerState {
    /// Creates an empty registry with client IDs starting at `1`.
    pub(super) fn new() -> Self {
        Self {
            clients: RwLock::new(HashMap::new()),
            next_id: AtomicU64::new(1),
        }
    }

    /// Registers a client and returns its ID and assigned username.
    ///
    /// The generated username has the form `User_<id>`. The client's address
    /// and username are stored until [`Self::remove_client`] is called.
    ///
    /// # Returns
    ///
    /// The newly assigned client ID and corresponding username.
    pub(super) fn register_client(&self, address: SocketAddr) -> (ClientId, String) {
        let client_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let username = format!("User_{client_id}");
        let client_info = ClientInfo {
            username: username.clone(),
            address,
        };

        let previous = self
            .clients
            .write()
            .expect("Server state lock poisoned")
            .insert(client_id, client_info);
        debug_assert!(previous.is_none());

        (client_id, username)
    }

    /// Removes a client from the active registry.
    ///
    /// Removing an ID that is not present is a no-op.
    pub(super) fn remove_client(&self, client_id: ClientId) {
        let _ = self
            .clients
            .write()
            .expect("Server state lock poisoned")
            .remove(&client_id);
    }

    /// Returns the number of clients currently in the registry.
    ///
    /// A client remains counted until its connection task removes its record.
    pub(super) fn active_count(&self) -> usize {
        self.clients
            .read()
            .expect("Server state lock poisoned")
            .len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{collections::HashSet, sync::Arc};

    #[test]
    fn stores_client_details_and_removes_client() {
        let state = ServerState::new();
        let address: SocketAddr = "127.0.0.1:8080".parse().unwrap();

        let (client_id, username) = state.register_client(address);

        assert_eq!(client_id, 1);
        assert_eq!(username, "User_1");
        assert_eq!(state.active_count(), 1);

        let clients = state.clients.read().unwrap();
        let client_info = clients.get(&client_id).unwrap();
        assert_eq!(client_info.username, username);
        assert_eq!(client_info.address, address);
        drop(clients);

        state.remove_client(client_id);

        assert_eq!(state.active_count(), 0);
    }

    #[tokio::test]
    async fn assigns_unique_ids_to_concurrent_clients() {
        let state = Arc::new(ServerState::new());
        let address: SocketAddr = "127.0.0.1:8080".parse().unwrap();
        let mut registrations = Vec::new();

        for _ in 0..32 {
            let state = Arc::clone(&state);
            registrations.push(tokio::spawn(
                async move { state.register_client(address).0 },
            ));
        }

        let mut client_ids = HashSet::new();
        for registration in registrations {
            client_ids.insert(registration.await.unwrap());
        }

        assert_eq!(client_ids.len(), 32);
        assert_eq!(state.active_count(), 32);
    }
}
