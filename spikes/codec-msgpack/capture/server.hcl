# Nomad 2.0.7 server for the codec capture: advertises the recording proxy as
# its RPC address so that every client RPC passes through it.
data_dir = "/tmp/nomad"
bind_addr = "0.0.0.0"
advertise {
  rpc  = "10.89.77.20:4647"
  http = "10.89.77.10:4646"
  serf = "10.89.77.10:4648"
}
server {
  enabled          = true
  bootstrap_expect = 1
}
