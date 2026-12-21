# Client settings common to the `reference-sched` compose profile; each
# node's own come second, from sched-client<N>.hcl.
client {
  # CPU fingerprinting returns zero inside containers on VMs, so pin a value.
  cpu_total_compute = 4000
  # Pinned too: the VM's memory would differ between hosts and runs.
  memory_total_mb = 2048
  # The internal network has no default route to find the interface by.
  network_interface = "eth0"
  server_join {
    retry_join = ["10.89.240.12"]
  }
}
