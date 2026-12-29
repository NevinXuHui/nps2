package proxy

import (
	"bufio"

	"context"
	"github.com/djylb/netx"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/djylb/netx/socks5"
	"github.com/djylb/nps/lib/accesslog"
	"github.com/djylb/nps/lib/conn"
	"github.com/djylb/nps/lib/model"
)

func auditStore(t *testing.T) *accesslog.Store {
	t.Helper()
	s, err := accesslog.Open(t.TempDir(), nil, 30)
	if err != nil {
		t.Fatal(err)
	}
	accesslog.SetDefault(s)
	t.Cleanup(func() { accesslog.SetDefault(nil); s.Close() })
	return s
}

func TestTCPConnectionAudit(t *testing.T) {
	store := auditStore(t)
	backend, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer backend.Close()
	go func() {
		c, err := backend.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		buf := make([]byte, 5)
		if _, err = io.ReadFull(c, buf); err == nil {
			c.Write(buf)
		}
	}()
	task := &model.Tunnel{Id: 9, Mode: "tcp", Client: &model.Client{Id: 1, Cnf: &model.Config{}, Flow: &model.Flow{}}, Flow: &model.Flow{}, Target: &model.Target{TargetStr: backend.Addr().String()}}
	s := NewTunnelModeServer(ProcessTunnel, &localDialBridge{links: make(chan *conn.Link, 4)}, task, true)
	client, server := tcpConnPair(t)
	defer client.Close()
	done := make(chan struct{})
	go func() { s.handleConn(server); close(done) }()
	client.SetDeadline(time.Now().Add(3 * time.Second))
	client.Write([]byte("hello"))
	b := make([]byte, 5)
	if _, err = io.ReadFull(client, b); err != nil {
		t.Fatal(err)
	}
	client.Close()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("relay stuck")
	}
	res, err := store.Query(context.Background(), accesslog.Filter{TunnelID: 9})
	if err != nil || res.Total != 1 {
		t.Fatalf("query %+v %v", res, err)
	}
	r := res.Rows[0]
	if r.BytesIn != 5 || r.BytesOut != 5 || r.EndedAt == nil || r.Target != backend.Addr().String() {
		t.Fatalf("audit %+v", r)
	}
}

func TestHTTPKeepAliveRequestAudit(t *testing.T) {
	store := auditStore(t)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(201); io.WriteString(w, "hello") }))
	defer backend.Close()
	host := strings.TrimPrefix(backend.URL, "http://")
	s := newTestHTTPProxyServer(t)
	client, server := tcpConnPair(t)
	done := make(chan error, 1)
	go func() { done <- ProcessHttp(conn.NewConn(server), s) }()
	client.SetDeadline(time.Now().Add(3 * time.Second))
	reader := bufio.NewReader(client)
	for _, path := range []string{"/one?token=private", "/two"} {
		if _, err := io.WriteString(client, "GET http://"+host+path+" HTTP/1.1\r\nHost: "+host+"\r\n\r\n"); err != nil {
			t.Fatal(err)
		}
		res, err := http.ReadResponse(reader, nil)
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, res.Body)
		res.Body.Close()
	}
	client.Close()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("proxy stuck")
	}
	res, err := store.Query(context.Background(), accesslog.Filter{Kind: "http", StatusCode: 201})
	if err != nil || res.Total != 2 {
		t.Fatalf("request query: %+v %v", res, err)
	}
	for _, r := range res.Rows {
		if r.BytesOut != 5 || r.State != "closed" || strings.Contains(r.Path, "?") {
			t.Fatalf("request metadata %+v", r)
		}
	}
}

// The production server side must be used here: the existing datagram test
// bridge identifies as a client and intentionally does not write server logs.
type auditUDPBridge struct{ *testUDP5Bridge }

func (*auditUDPBridge) IsServer() bool { return true }

func TestSocks5UDPDestinationAudit(t *testing.T) {
	store := auditStore(t)
	bridge := &auditUDPBridge{&testUDP5Bridge{peers: make(chan net.Conn, 1)}}
	task := newTestSocks5Task(0, "mixProxy")
	task.Id = 12
	s := NewTunnelModeServer(ProcessMix, bridge, task, false)
	control, server := tcpConnPair(t)
	defer control.Close()
	defer server.Close()
	session, err := s.dialSocks5Packet(context.Background(), &socks5.Request{Conn: server})
	if err != nil {
		t.Fatal(err)
	}
	peer := <-bridge.peers
	defer peer.Close()
	peer.SetDeadline(time.Now().Add(3 * time.Second))
	framed := netx.NewFramedConn(peer, netx.WithFramedDatagrams())
	go func() {
		buf := make([]byte, 65535)
		for range 2 {
			n, e := framed.Read(buf)
			if e != nil {
				return
			}
			if _, e = framed.Write(buf[:n]); e != nil {
				return
			}
		}
	}()
	for _, target := range []string{"192.0.2.1:53", "192.0.2.2:53"} {
		dst, _ := netx.ParseAddr(target)
		if _, err = session.WriteTo([]byte("hello"), dst); err != nil {
			t.Fatal(err)
		}
		if _, _, err = session.ReadFrom(make([]byte, 32)); err != nil {
			t.Fatal(err)
		}
	}
	session.Close()
	res, err := store.Query(context.Background(), accesslog.Filter{TunnelID: 12})
	if err != nil || res.Total != 2 {
		t.Fatalf("destination logs: %+v %v", res, err)
	}
	for _, r := range res.Rows {
		if r.BytesIn != 5 || r.BytesOut != 5 || r.State != "closed" {
			t.Fatalf("UDP metadata: %+v", r)
		}
	}
}
