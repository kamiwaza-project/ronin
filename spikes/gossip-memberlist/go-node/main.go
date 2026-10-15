// Go reference node for the gossip spike (ADR-0004): runs hashicorp/memberlist
// or hashicorp/serf (MPL-2.0, the versions Nomad 2.0.7 embeds) and reports
// whether an expected peer became alive.
//
//	go-node -mode serf -name go1 -bind 127.0.0.1:7946 [-key B64] [-join ADDR]
//	        [-expect NAME] [-timeout 10s]
//
// Prints one JSON line per membership change and exits 0 once -expect is alive
// (or after -timeout without -expect), 1 if -expect never became alive.
package main

import (
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strconv"
	"time"

	"github.com/hashicorp/memberlist"
	"github.com/hashicorp/serf/serf"
)

type event struct {
	Event string            `json:"event"`
	Name  string            `json:"name"`
	Addr  string            `json:"addr"`
	Tags  map[string]string `json:"tags,omitempty"`
	Meta  string            `json:"meta,omitempty"`
}

func emit(e event) {
	b, _ := json.Marshal(e)
	fmt.Println(string(b))
}

type mlEvents struct{ seen chan string }

func (m mlEvents) NotifyJoin(n *memberlist.Node) {
	emit(event{Event: "join", Name: n.Name, Addr: n.Address(), Meta: string(n.Meta)})
	m.seen <- n.Name
}
func (m mlEvents) NotifyLeave(n *memberlist.Node) {
	emit(event{Event: "leave", Name: n.Name, Addr: n.Address()})
}
func (m mlEvents) NotifyUpdate(n *memberlist.Node) {
	emit(event{Event: "update", Name: n.Name, Addr: n.Address(), Meta: string(n.Meta)})
}

func main() {
	mode := flag.String("mode", "serf", "memberlist or serf")
	name := flag.String("name", "go1", "node name")
	bind := flag.String("bind", "127.0.0.1:7946", "bind address")
	key := flag.String("key", "", "base64 gossip encryption key")
	join := flag.String("join", "", "address to join")
	expect := flag.String("expect", "", "node name that must become alive")
	timeout := flag.Duration("timeout", 10*time.Second, "how long to wait")
	verbose := flag.Bool("v", false, "log memberlist/serf internals to stderr")
	hold := flag.Duration("hold", 0, "after -expect is alive, wait this long and require it is still alive")
	flag.Parse()

	host, portStr, err := net.SplitHostPort(*bind)
	if err != nil {
		log.Fatal(err)
	}
	port, _ := strconv.Atoi(portStr)

	ml := memberlist.DefaultLANConfig()
	ml.Name = *name
	ml.BindAddr, ml.BindPort = host, port
	ml.AdvertiseAddr, ml.AdvertisePort = host, port
	logOut := io.Discard
	if *verbose {
		logOut = os.Stderr
	}
	ml.LogOutput = logOut
	if *key != "" {
		k, err := base64.StdEncoding.DecodeString(*key)
		if err != nil {
			log.Fatal(err)
		}
		ml.SecretKey = k
	}

	seen := make(chan string, 64)
	var members func() []string
	var alive func(string) bool
	var doJoin func(string) error

	switch *mode {
	case "memberlist":
		ml.Events = mlEvents{seen}
		list, err := memberlist.Create(ml)
		if err != nil {
			log.Fatal(err)
		}
		members = func() []string {
			var out []string
			for _, m := range list.Members() {
				out = append(out, m.Name)
			}
			return out
		}
		doJoin = func(a string) error { _, err := list.Join([]string{a}); return err }
		alive = func(n string) bool {
			for _, m := range list.Members() {
				if m.Name == n && m.State == memberlist.StateAlive {
					return true
				}
			}
			return false
		}
	case "serf":
		events := make(chan serf.Event, 64)
		conf := serf.DefaultConfig()
		conf.NodeName = *name
		conf.MemberlistConfig = ml
		conf.EventCh = events
		conf.LogOutput = logOut
		conf.Tags = map[string]string{"role": "nomad", "region": "global", "dc": "dc1"}
		s, err := serf.Create(conf)
		if err != nil {
			log.Fatal(err)
		}
		go func() {
			for e := range events {
				me, ok := e.(serf.MemberEvent)
				if !ok {
					continue
				}
				for _, m := range me.Members {
					emit(event{Event: me.Type.String(), Name: m.Name, Addr: net.JoinHostPort(m.Addr.String(), strconv.Itoa(int(m.Port))), Tags: m.Tags})
					if me.Type == serf.EventMemberJoin {
						seen <- m.Name
					}
				}
			}
		}()
		members = func() []string {
			var out []string
			for _, m := range s.Members() {
				out = append(out, m.Name+":"+m.Status.String())
			}
			return out
		}
		doJoin = func(a string) error { _, err := s.Join([]string{a}, false); return err }
		alive = func(n string) bool {
			for _, m := range s.Members() {
				if m.Name == n && m.Status == serf.StatusAlive {
					return true
				}
			}
			return false
		}
	default:
		log.Fatalf("unknown mode %q", *mode)
	}

	if *join != "" {
		if err := doJoin(*join); err != nil {
			emit(event{Event: "join-error", Name: err.Error()})
		}
	}

	deadline := time.After(*timeout)
	for {
		select {
		case n := <-seen:
			if *expect != "" && n == *expect {
				emit(event{Event: "expected-alive", Name: fmt.Sprint(members())})
				time.Sleep(time.Second + *hold) // let the peer finish its side of the exchange
				if !alive(n) {
					emit(event{Event: "expected-not-alive-after-hold", Name: fmt.Sprint(members())})
					os.Exit(2)
				}
				emit(event{Event: "still-alive-after-hold", Name: fmt.Sprint(members())})
				os.Exit(0)
			}
		case <-deadline:
			emit(event{Event: "timeout", Name: fmt.Sprint(members())})
			if *expect != "" {
				os.Exit(1)
			}
			os.Exit(0)
		}
	}
}
