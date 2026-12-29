package proxy

import (
	"errors"
	"fmt"
	"github.com/djylb/nps/lib/accesslog"
	"net"
	"strconv"

	"github.com/djylb/netx"
	"github.com/djylb/netx/httpproxy"
	"github.com/djylb/netx/socks5"
	"github.com/djylb/nps/lib/conn"
	"github.com/djylb/nps/lib/model"
)

type TunnelModeServer struct {
	*BaseServer
	process           process
	address           string
	listener          net.Listener
	socks5            *socks5.Server
	httpProxy         *httpproxy.Server
	activeConnections netx.ConnGroup
}

// NewTunnelModeServer tcp|host|mixproxy
func NewTunnelModeServer(process process, bridge NetBridge, task *model.Tunnel, allowLocalProxy bool) *TunnelModeServer {
	s := &TunnelModeServer{
		BaseServer:        NewBaseServer(bridge, task, allowLocalProxy),
		process:           process,
		activeConnections: netx.ConnGroup{},
	}
	s.socks5 = newSocks5Server(s)
	s.httpProxy = newHTTPProxyServer(s)
	return s
}

// Bind opens the TCP listener and, for SOCKS5, the UDP associate socket.
func (s *TunnelModeServer) Bind() error {
	return s.BindLocked(func() error {
		if s.listener != nil {
			return nil
		}
		s.address = net.JoinHostPort(s.Task.ListenIP(), strconv.Itoa(s.Task.Port))

		var udp net.PacketConn
		if s.usesSocks5UDP() {
			var err error
			if udp, err = listenSocks5UDP(s.Bridge, s.Task, s.address); err != nil {
				return err
			}
		}
		listen := func(address string) (net.Listener, error) { return net.Listen("tcp", address) }
		if mode := s.Task.View().Mode; mode == "tcpTrans" || mode == "p2pt" {
			listen = listenTransparent
		}
		listener, err := listen(s.address)
		if err != nil {
			if udp != nil {
				_ = udp.Close()
			}
			return err
		}
		s.socks5.UDPSocket = udp
		s.listener = listener
		return nil
	})
}

func (s *TunnelModeServer) Start() error {
	if err := s.Bind(); err != nil {
		return err
	}
	_ = conn.Accept(s.listener, s.handleConn)
	_ = s.socks5.Close()
	_ = s.httpProxy.Close()
	return nil
}

func (s *TunnelModeServer) Close() error {
	var listener net.Listener
	s.MarkClosed(func() {
		listener = s.listener
	})
	_ = s.activeConnections.Close()
	_ = s.socks5.Close()
	_ = s.httpProxy.Close()
	if listener == nil {
		return nil
	}
	if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}

func (s *TunnelModeServer) ServeVirtual(c net.Conn) {
	if c != nil {
		go s.handleConn(c)
	}
}

func (s *TunnelModeServer) DialVirtual(rAddr string) (net.Conn, error) {
	remote, err := conn.ParseTCPAddr(rAddr)
	if err != nil {
		return nil, fmt.Errorf("invalid remote addr %q: %w", rAddr, err)
	}
	local, _ := conn.ParseTCPAddr(s.address)
	a, b := net.Pipe()
	// handleConn owns the server end and closes it.
	//noinspection GoResourceLeak
	go s.handleConn(netx.NewAddrOverrideConn(b, local, remote))
	return a, nil
}

func (s *TunnelModeServer) handleConn(c net.Conn) {
	if c == nil {
		return
	}
	remove, err := s.activeConnections.Add(c)
	if err != nil {
		_ = c.Close()
		return
	}
	defer func() {
		remove()
		_ = c.Close()
	}()

	client := s.Task.ClientSnapshot()
	c, audit := s.recordConnection(c, client)
	defer audit.Finish(nil)
	if s.Bridge.IsServer() {
		release, err := s.AcquireForwarding(client, s.Task.ControlGroupForClient(client))
		if err != nil {
			audit.SetError(err)
			limitExceeded(s.Task, client.Flow, err)
			_ = c.Close()
			return
		}
		defer release()
	}
	trace("tcp connection", "client", client.Id, "tunnel", s.Task.Id, "src_ip", srcIP(c.RemoteAddr()))

	audit.SetError(s.process(conn.NewConn(c), s))
}

func (s *TunnelModeServer) usesSocks5UDP() bool {
	if s == nil || s.Task == nil {
		return false
	}
	_, socksEnabled := effectiveMixProxyFlags(s.Task)
	return socksEnabled
}

type process func(c *conn.Conn, s *TunnelModeServer) error

// ProcessTunnel tcp proxy
func ProcessTunnel(c *conn.Conn, s *TunnelModeServer) error {
	client := s.Task.ClientSnapshot()
	flows := []conn.Flow{s.Task.Flow, client.Flow}
	err := s.DealTarget(c, client, nil, conn.LinkTCP, nil, flows, s.Task)
	if !errors.Is(err, model.ErrNoTarget) {
		return err
	}
	if s.Bridge.IsServer() {
		_ = c.Close()
		relayFailed(s.Task, "", err)
		return err
	}
	target := s.Task.View().Target
	return s.DealClient(c, client, "", nil, conn.LinkTCP, nil, flows, target.ProxyProtocol, target.LocalProxy, s.Task)
}

func (s *BaseServer) recordConnection(c net.Conn, client *model.Client) (net.Conn, *accesslog.Session) {
	if !s.Bridge.IsServer() || accesslog.Default() == nil {
		return c, nil
	}
	r := accesslog.Record{Kind: "connection", Protocol: s.Task.Mode, TunnelID: s.Task.Id, ClientID: client.Id, Source: c.RemoteAddr().String(), Listener: c.LocalAddr().String()}
	if target := s.Task.View().Target; target != nil {
		r.Target = target.TargetStr
	}
	a := accesslog.Start(r)
	if a == nil {
		return c, nil
	}
	return &accesslog.CountConn{Conn: c, Session: a}, a
}
