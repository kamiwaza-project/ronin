# Client settings for the `reference-cluster` compose profile.
client {
  # CPU fingerprinting returns zero inside containers on VMs, so pin a value.
  cpu_total_compute = 4000
  # The internal network has no default route to find the interface by.
  network_interface = "eth0"
  server_join {
    retry_join = ["10.89.240.11", "10.89.240.12", "10.89.240.13"]
  }
}

# The dev agent enables raw_exec; a plain client does not.
plugin "raw_exec" {
  config {
    enabled = true
  }
}
