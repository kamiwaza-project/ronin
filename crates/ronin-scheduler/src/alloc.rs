//! Allocation helpers shared by the scheduler.

use ronin_structs::Allocation;

/// Client statuses after which an allocation runs no more.
pub const CLIENT_TERMINAL: [&str; 3] = ["complete", "failed", "lost"];

/// Desired to run and not stopped on its client: it holds resources.
#[must_use]
pub fn is_live(alloc: &Allocation) -> bool {
    alloc.desired_status == "run" && !CLIENT_TERMINAL.contains(&alloc.client_status.as_str())
}
