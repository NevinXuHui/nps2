package proxy

import (
	"bufio"
	"bytes"
	"context"
	"github.com/djylb/netx"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/djylb/nps/lib/accesslog"
	"github.com/djylb/nps/lib/common"
	"github.com/djylb/nps/lib/conn"
	"github.com/djylb/nps/lib/file"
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
	task := &file.Tunnel{Id: 9, Mode: "tcp", Client: &file.Client{Id: 1, Cnf: &file.Config{}, Flow: &file.Flow{}}, Flow: &file.Flow{}, Target: &file.Target{TargetStr: backend.Addr().String()}}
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
	registry, err := newSocks5UDPRegistry(bridge, task, false, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer registry.Close()
	control, server := tcpConnPair(t)
	defer control.Close()
	session, err := registry.newSession(server, 0)
	if err != nil {
		t.Fatal(err)
	}
	peer := <-bridge.peers
	defer peer.Close()
	peer.SetDeadline(time.Now().Add(3 * time.Second))
	framed := netx.NewFramedConn(peer, netx.WithFramedDatagrams())
	visitor, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	defer visitor.Close()
	visitor.SetDeadline(time.Now().Add(3 * time.Second))
	session.bindClientAddr(visitor.LocalAddr().(*net.UDPAddr))
	session.start()
	for _, target := range []string{"192.0.2.1:53", "192.0.2.2:53"} {
		dst, _ := net.ResolveUDPAddr("udp4", target)
		var packet bytes.Buffer
		if err = writeSocks5Datagram(&packet, dst, []byte("hello")); err != nil {
			t.Fatal(err)
		}
		buf := common.BufPool.Get()
		copy(buf, packet.Bytes())
		if !session.enqueue(buf, packet.Len()) {
			t.Fatal("enqueue failed")
		}
		received := make([]byte, 65535)
		n, err := framed.Read(received)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = framed.Write(received[:n]); err != nil {
			t.Fatal(err)
		}
		if _, _, err = visitor.ReadFromUDP(received); err != nil {
			t.Fatal(err)
		}
	}
	session.Close()
	session.Wait()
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
