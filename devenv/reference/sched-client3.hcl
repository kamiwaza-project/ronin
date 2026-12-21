# sched-client3 (`reference-sched`): dc2, pool edge, class edge, no raw_exec.
datacenter = "dc2"

client {
  node_pool  = "edge"
  node_class = "edge"
  meta {
    rack = "r3"
  }
}
