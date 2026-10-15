# Reference Nomad agent settings for the `reference` compose profile.
# CPU fingerprinting returns zero inside containers on VMs, so pin a value.
client {
  cpu_total_compute = 4000
}
