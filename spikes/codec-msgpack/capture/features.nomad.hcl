# Exercises 2.0 job fields so their wire types can be captured (docs/protocol/schema).
job "features" {
  datacenters = ["*"]
  type        = "service"

  ui {
    description = "Capture of **2.0** job fields"
    link {
      label = "Docs"
      url   = "https://developer.hashicorp.com/nomad"
    }
  }

  group "g" {
    disconnect {
      lost_after = "1h"
      replace    = false
      reconcile  = "keep_original"
    }

    task "t" {
      driver = "raw_exec"
      config {
        command = "/bin/sh"
        args    = ["-c", "while true; do sleep 1; done"]
      }

      identity {
        env  = true
        file = true
      }

      identity {
        name          = "extra"
        aud           = ["capture.example"]
        file          = true
        filepath      = "local/extra.jwt"
        ttl           = "1h"
        change_mode   = "signal"
        change_signal = "SIGHUP"
      }

      action "hello" {
        command = "/bin/echo"
        args    = ["hi"]
      }

      template {
        data        = "once={{ env \"NOMAD_ALLOC_ID\" }}"
        destination = "local/once.txt"
        once        = true
      }

      resources {
        cpu    = 50
        memory = 32
      }
    }
  }
}
