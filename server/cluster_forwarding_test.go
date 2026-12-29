package server

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"crypto/tls"
	"github.com/djylb/nps/lib/acl"
	"github.com/djylb/nps/lib/conn"
	"github.com/djylb/nps/lib/file"
	"github.com/djylb/nps/lib/model"
	"github.com/djylb/nps/lib/proxy"
	"github.com/djylb/nps/server/httpproxy"
)

type forwardingBridge struct{}

func (forwardingBridge) IsServer() bool                   { return true }
func (forwardingBridge) CliProcess(*conn.Conn, string)    {}
func (b forwardingBridge) Session(int) conn.ClientSession { return b }
func (forwardingBridge) LinkCert() *tls.Certificate       { return nil }
func (forwardingBridge) GlobalSource() *acl.Source        { return nil }
func (forwardingBridge) OpenLink(l *conn.Link, _ int) (net.Conn, error) {
	return net.Dial(l.ConnType, l.Host)
}

// Bootstrap happens in a child so cluster globals cannot leak into other tests.
func TestClusterClientRebindActiveForwarding(t *testing.T) {
	if os.Getenv("NPS_FORWARDING_CHILD") == "" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestClusterClientRebindActiveForwarding$", "-test.v")
		cmd.Env = append(os.Environ(), "NPS_FORWARDING_CHILD=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		return
	}
	db := file.New(t.TempDir())
	if err := db.JsonDb.ConfigureCluster(&reviewCommandBackend{}, "a"); err != nil {
		t.Fatal(err)
	}

	db.JsonDb.RunPath = t.TempDir()
	c := &file.Client{Id: 1, Cnf: &file.Config{}, Flow: &file.Flow{}}
	if err := db.JsonDb.ClusterSave("clients", c); err != nil {
		t.Fatal(err)
	}
	c, _ = db.GetClient(1)
	tcp, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer tcp.Close()
	go func() {
		for {
			p, e := tcp.Accept()
			if e != nil {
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
		b := make([]byte, 65536)
		for {
			n, a, e := udp.ReadFrom(b)
			if e != nil {
				return
			}
			udp.WriteTo(b[:n], a)
		}
	}()
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "rebind-ok") }))
	defer backend.Close()
	task := &file.Tunnel{Id: 101, Node: "a", Mode: "tcp", Client: c, Flow: &file.Flow{}, Target: &file.Target{LocalProxy: true, TargetStr: tcp.Addr().String()}}
	ut := &file.Tunnel{Id: 102, Node: "a", Mode: "udp", ServerIp: "127.0.0.1", Client: c, Flow: &file.Flow{}, Target: &file.Target{LocalProxy: true, TargetStr: udp.LocalAddr().String()}}
	// Reserve a port before Bind; release immediately before the actual listener.
	port, e := net.ListenPacket("udp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	ut.Port = port.LocalAddr().(*net.UDPAddr).Port
	port.Close()
	h := &file.Host{Id: 103, Node: "a", Host: "rebind.test", Scheme: "all", Location: "/", Client: c, Flow: &file.Flow{}, Target: &file.Target{LocalProxy: true, TargetStr: strings.TrimPrefix(backend.URL, "http://")}}
	db.JsonDb.Tasks.Store(task.Id, task)
	db.JsonDb.Tasks.Store(ut.Id, ut)
	if err := db.NewHost(h); err != nil {
		t.Fatal(err)
	}
	ts := proxy.NewTunnelModeServer(proxy.ProcessTunnel, forwardingBridge{}, task, true)
	defer ts.Close()
	us := proxy.NewUdpModeServer(forwardingBridge{}, ut, true)
	if e := us.Bind(); e != nil {
		t.Fatal(e)
	}
	go us.Start()
	defer us.Close()
	hp := httpproxy.NewHttpProxy(db, forwardingBridge{}, nil, 0, 0, 0, "", false, true, httpproxy.NewPlans())
	hp.ResponseHeaderTimeout = 5 * time.Second
	hs := httpproxy.NewHttpServer(hp, nil)
	httpFront := httptest.NewServer(hs.NewServer(0, "http").Handler)
	defer httpFront.Close()
	tr := &http.Transport{DisableKeepAlives: true}
	defer tr.CloseIdleConnections()
	hc := &http.Client{Transport: tr, Timeout: 5 * time.Second}
	payload := bytes.Repeat([]byte("r"), 32*1024)
	var wg sync.WaitGroup
	done := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 300; i++ {
			next := &file.Client{Id: 1, Cnf: &file.Config{Compress: i%2 == 0}, Flow: &file.Flow{FlowLimit: int64(1000 + i)}, MaxConn: 1000 + i%2, SourceLists: model.SourceLists{BlackIpList: []string{fmt.Sprintf("192.0.2.%d", 1+i%2)}}}
			if e := db.JsonDb.ClusterSave("clients", next); e != nil {
				t.Error(e)
				break
			}
			time.Sleep(time.Millisecond)
		}
		close(done)
	}()
	for i := 0; i < 100; i++ {
		p, e := ts.DialVirtual("127.0.0.1:12345")
		if e != nil {
			t.Fatal(e)
		}
		p.SetDeadline(time.Now().Add(5 * time.Second))
		go func() { p.Write(payload) }()
		got := make([]byte, len(payload))
		_, e = io.ReadFull(p, got)
		p.Close()
		if e != nil || !bytes.Equal(got, payload) {
			t.Fatalf("TCP: %v", e)
		}
		u, e := net.Dial("udp", net.JoinHostPort("127.0.0.1", fmt.Sprint(ut.Port)))
		if e != nil {
			t.Fatal(e)
		}
		u.SetDeadline(time.Now().Add(5 * time.Second))
		u.Write([]byte("udp"))
		b := make([]byte, 3)
		_, e = io.ReadFull(u, b)
		u.Close()
		if e != nil || string(b) != "udp" {
			t.Fatalf("UDP: %v", e)
		}
		req, _ := http.NewRequest("GET", httpFront.URL, nil)
		req.Host = h.Host
		req.SetBasicAuth("u", "")
		resp, e := hc.Do(req)
		if e != nil {
			t.Fatal(e)
		}
		body, e := io.ReadAll(resp.Body)
		resp.Body.Close()
		if e != nil || resp.StatusCode != 200 || string(body) != "rebind-ok" {
			t.Fatalf("HTTP: %d %q %v", resp.StatusCode, body, e)
		}
	}
	<-done
	wg.Wait()
	us.Close()
	currentBeforePolicy, _ := db.GetClient(1)
	deadline := time.Now().Add(5 * time.Second)
	for currentBeforePolicy.CurrentConnections() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if currentBeforePolicy.CurrentConnections() != 0 {
		t.Fatal("forwarding slots leaked")
	}
	// Confirm new requests see changed authentication, ACL and connection caps.
	checkHTTP := func(want int, user, password string) {
		t.Helper()
		req, _ := http.NewRequest("GET", httpFront.URL, nil)
		req.Host = h.Host
		req.SetBasicAuth(user, password)
		resp, e := hc.Do(req)
		if want == 0 {
			if e == nil {
				resp.Body.Close()
				t.Fatal("source ACL allowed blocked request")
			}
			return
		}
		if e != nil {
			t.Fatal(e)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("HTTP policy: got %d, want %d", resp.StatusCode, want)
		}
	}
	policy := &file.Client{Id: 1, Cnf: &file.Config{U: "user", P: "secret"}, Flow: &file.Flow{}, MaxConn: 1}
	if e := db.JsonDb.ClusterSave("clients", policy); e != nil {
		t.Fatal(e)
	}
	checkHTTP(401, "wrong", "wrong")
	checkHTTP(200, "user", "secret")
	current, _ := db.GetClient(1)
	if !current.GetConn() {
		t.Fatal("reserve client cap")
	}
	checkHTTP(429, "user", "secret")
	current.CutConn()
	policy.SourceLists.BlackIpList = []string{"127.0.0.1"}
	if e := db.JsonDb.ClusterSave("clients", policy); e != nil {
		t.Fatal(e)
	}
	checkHTTP(0, "user", "secret")
}
