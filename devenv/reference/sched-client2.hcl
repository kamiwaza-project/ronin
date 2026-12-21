# sched-client2 (`reference-sched`): dc2, pool default, class beta, raw_exec.
datacenter = "dc2"

client {
  node_pool  = "default"
  node_class = "beta"
  meta {
    rack        = "r2"
    tags        = "b,c"
    app_version = "2.1.0"
    zone        = "z2"
  }
}

plugin "raw_exec" {
  config {
    enabled = true
  }
}
