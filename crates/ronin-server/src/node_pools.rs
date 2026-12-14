//! Node pools (spec 01: node pools; public API docs
//! <https://developer.hashicorp.com/nomad/api-docs/node-pools>; recorded
//! scenario `node_pools.toml`; jobs HTTP API plan H12, Q71–Q73).
//!
//! Every cluster has the built-in pools `all` (every node) and `default`
//! (nodes and jobs that name no pool). A dev agent writes them before
//! anything else, at index 1, as the reference does (Q71).

use ronin_state::StateStore;
use ronin_structs::NodePool;

/// The pool every node is in.
pub const POOL_ALL: &str = "all";
/// The pool of nodes and jobs that name none.
pub const POOL_DEFAULT: &str = "default";
/// `all`'s description (recorded).
pub const DESC_ALL: &str = "Node pool with all nodes in the cluster.";
/// `default`'s description (recorded).
pub const DESC_DEFAULT: &str = "Default node pool.";
/// A pool's node identity TTL when it sets none: 24 h (recorded).
pub const DEFAULT_NODE_IDENTITY_TTL: i64 = 24 * 60 * 60 * 1_000_000_000;

/// The built-in pools, as a fresh agent has them (recorded, without
/// indexes).
#[must_use]
pub fn builtin_pools() -> [NodePool; 2] {
    [(POOL_ALL, DESC_ALL), (POOL_DEFAULT, DESC_DEFAULT)].map(|(name, description)| NodePool {
        name: name.to_owned(),
        description: description.to_owned(),
        node_identity_ttl: DEFAULT_NODE_IDENTITY_TTL,
        ..NodePool::default()
    })
}

/// Writes the built-in pools as the store's next write (index 1 in a
/// fresh store).
pub fn bootstrap(store: &mut StateStore) {
    let mut txn = store.next_txn();
    let index = txn.index();
    for pool in builtin_pools() {
        txn.upsert_node_pool(NodePool {
            create_index: index,
            modify_index: index,
            ..pool
        });
    }
    txn.commit();
}
