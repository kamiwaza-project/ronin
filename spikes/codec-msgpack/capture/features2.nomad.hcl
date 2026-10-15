# Blocks whose wire shape the public docs leave open (docs/protocol/schema).
job "features2" {
  datacenters = ["*"]
  type        = "batch"

  group "g" {
    task "t" {
      driver = "raw_exec"
      config {
        command = "/bin/true"
      }

      consul {
        cluster = "default"
      }

      secret "s" {
        provider = "nomad"
        path     = "nomad/jobs/capture"
      }

      resources {
        cpu    = 50
        memory = 32
        numa {
          affinity = "none"
        }
      }
    }
  }
}
