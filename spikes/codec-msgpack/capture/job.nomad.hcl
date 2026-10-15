job "capture" {
  datacenters = ["*"]
  type        = "service"

  group "g" {
    count = 1

    service {
      name     = "capture-svc"
      provider = "nomad"
    }

    task "t" {
      driver = "raw_exec"
      config {
        command = "/bin/sh"
        args    = ["-c", "echo started; while true; do echo tick; sleep 1; done"]
      }
      template {
        data        = "value={{ with nomadVar \"nomad/jobs/capture\" }}{{ .key }}{{ end }}"
        destination = "local/out.txt"
      }
      resources {
        cpu    = 50
        memory = 32
      }
    }
  }
}
