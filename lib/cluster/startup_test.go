package cluster

import (
	"io"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

// A healthy tunnel can take more than one operation timeout for the complete
// handshake and schema checks, while every individual reply arrives on time.
func TestOpenAllowsSlowSuccessfulInitialization(t *testing.T) {
	dsn := os.Getenv("NPS_CLUSTER_TEST_DSN")
	if dsn == "" {
		t.Skip("explicit disposable NPS_CLUSTER_TEST_DSN required")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || !strings.HasPrefix(cfg.DBName, "nps_cluster_test_") || cfg.Net != "tcp" {
		t.Fatal("refusing connection outside explicit disposable TCP test database")
	}
	ready := testStore(t, "startup-control")
	if err := ready.DB.Ping(); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	upstream := cfg.Addr
	go func() {
		down, err := listener.Accept()
		if err != nil {
			return
		}
		defer down.Close()
		up, err := net.DialTimeout("tcp", upstream, 5*time.Second)
		if err != nil {
			return
		}
		defer up.Close()
		t.Cleanup(func() { down.Close(); up.Close() })
		go func() { io.Copy(up, down); up.Close(); down.Close() }()
		buf := make([]byte, 64<<10)
		for {
			n, err := up.Read(buf)
			if n > 0 {
				time.Sleep(1500 * time.Millisecond)
				if _, writeErr := down.Write(buf[:n]); writeErr != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}()
	cfg.Addr = listener.Addr().String()
	started := time.Now()
	s, err := Open(cfg.FormatDSN(), "slow-startup")
	if err != nil {
		t.Fatalf("healthy delayed initialization failed after %s: %v", time.Since(started), err)
	}
	defer s.DB.Close()
	if elapsed := time.Since(started); elapsed <= operationTimeout {
		t.Fatalf("fixture did not exceed one operation budget: %s", elapsed)
	}
}
