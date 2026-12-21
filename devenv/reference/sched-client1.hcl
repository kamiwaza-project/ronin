# sched-client1 (`reference-sched`): dc1, pool default, class alpha, raw_exec.
datacenter = "dc1"

client {
  node_pool  = "default"
  node_class = "alpha"
  meta {
    rack        = "r1"
    tags        = "a,b"
    app_version = "1.4.0"
  }
}

plugin "raw_exec" {
  config {
    enabled = true
  }
}
