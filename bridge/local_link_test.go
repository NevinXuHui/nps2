package bridge

import (
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/djylb/nps/lib/conn"
)

func TestLocalLinkWithoutNPCMembership(t *testing.T) {
	tcp, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer tcp.Close()
	go func() {
		for {
			p, err := tcp.Accept()
			if err != nil {
				return
			}
			go func() { defer p.Close(); io.Copy(p, p) }()
		}
	}()
	udp, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	go func() {
		buffer := make([]byte, 32)
		for {
			n, addr, err := udp.ReadFrom(buffer)
			if err != nil {
				return
			}
			udp.WriteTo(buffer[:n], addr)
		}
	}()
	b := NewTunnel(useTestDb(t), &sync.Map{}, Options{CoreEntry: stubEntry{}, DisconnectTime: 30})
	for _, network := range []string{"tcp", "udp"} {
		addr := tcp.Addr().String()
		if network == "udp" {
			addr = udp.LocalAddr().String()
		}
		for _, id := range []int{1, -1} {
			t.Run(network+map[bool]string{true: "-explicit-local", false: "-virtual"}[id > 0], func(t *testing.T) {
				link := conn.NewLink(network, addr, false, false, "127.0.0.1:1234", id > 0)
				target, err := b.openLink(id, link, 0)
				if err != nil {
					t.Fatalf("local target rejected without NPC membership: %v", err)
				}
				defer target.Close()
				target.SetDeadline(time.Now().Add(time.Second))
				if _, err := target.Write([]byte("ping")); err != nil {
					t.Fatal(err)
				}
				buffer := make([]byte, 4)
				if _, err := io.ReadFull(target, buffer); err != nil {
					t.Fatal(err)
				}
				if string(buffer) != "ping" {
					t.Fatalf("local relay returned %q", buffer)
				}
			})
		}
		remote := conn.NewLink(network, addr, false, false, "127.0.0.1:1234", false)
		target, err := b.openLink(1, remote, 0)
		if err == nil {
			target.Close()
			t.Fatal("NPC-dependent target bypassed offline check")
		}
		if !strings.Contains(err.Error(), "not connect") {
			t.Fatalf("unexpected remote failure: %v", err)
		}
	}
}
