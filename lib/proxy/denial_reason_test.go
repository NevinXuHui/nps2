package proxy

import (
	"errors"
	"net"
	"strings"
	"testing"

	"github.com/djylb/nps/lib/acl"
	"github.com/djylb/nps/lib/conn"
	"github.com/djylb/nps/lib/model"
)

func TestOpenClientLinkDenialReasons(t *testing.T) {

	for _, tc := range []struct {
		name, reason string
		source       bool
	}{
		{"source", "source access denied", true},
		{"destination", "destination access denied", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &model.Client{Id: 3}
			task := &model.Tunnel{Id: 9, Mode: "mixProxy", Client: client}
			if tc.source {
				task.SetSourceLists(acl.DenyFirst, []string{"192.0.2.1"}, nil, acl.ScopeUser, "tunnel 9")
			} else {
				task.DestAclMode = model.AclWhitelist
				task.DestAclRules = "192.0.2.2"
				task.CompileDestACL()
			}
			local, peer := net.Pipe()
			defer local.Close()
			defer peer.Close()
			c := conn.NewConn(&remoteConn{Conn: local, remote: tcpAddr("192.0.2.1:5000")})
			s := &BaseServer{Task: task, Bridge: &localDialBridge{}}
			target, link, _, err := s.openClientLink(c, client, "198.51.100.1:80", "tcp", false, "", task)
			if !errors.Is(err, errProxyAccessDenied) || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("denial = %v, want %q wrapping original access denial", err, tc.reason)
			}
			if target != nil || link != nil {
				t.Fatal("denied request obtained a target link")
			}
		})
	}
}
