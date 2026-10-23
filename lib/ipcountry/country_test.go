package ipcountry

import (
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
)

func field(b []byte, n protowire.Number, value []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(b, n, protowire.BytesType), value)
}
func entry(code string, prefixes ...string) []byte {
	b := field(nil, 1, []byte(code))
	for _, s := range prefixes {
		p := netip.MustParsePrefix(s)
		cidr := field(nil, 1, p.Addr().AsSlice())
		cidr = protowire.AppendVarint(protowire.AppendTag(cidr, 2, protowire.VarintType), uint64(p.Bits()))
		b = field(b, 2, cidr)
	}
	return field(nil, 1, b)
}
func TestCountryLookupAndReload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "geoip.dat")
	r := new(Resolver)
	if got := r.Lookup(path, []string{"8.8.8.8"})[0]; got != unknown {
		t.Fatal(got)
	}
	data := append(entry("US", "8.0.0.0/8"), entry("CN", "8.8.8.0/24", "2400:3200::/32")...)
	data = append(data, entry("CLOUDFLARE", "1.1.1.0/24")...)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	ips := []string{"8.1.1.1", "8.8.8.8", "::ffff:8.8.8.8", "2400:3200::1", "1.1.1.1"}
	want := []string{"US", "CN", "CN", "CN", ""}
	for i, c := range r.Lookup(path, ips) {
		if c.Code != want[i] {
			t.Fatalf("%s: %+v", ips[i], c)
		}
		if c.Code == "CN" && c.Name != "中国" {
			t.Fatal(c)
		}
	}
	// An atomic replacement updates old records, too.
	if err := os.WriteFile(path+".new", entry("DE", "8.8.8.0/24"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path+".new", path); err != nil {
		t.Fatal(err)
	}
	if got := r.Lookup(path, []string{"8.8.8.8"})[0]; got.Code != "DE" {
		t.Fatal(got)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if got := r.Lookup(path, []string{"8.8.8.8"})[0]; got != unknown {
		t.Fatal(got)
	}
}
func TestSpecialAddressesConcurrent(t *testing.T) {
	cases := map[string]string{"127.0.0.1": "本机", "::1": "本机", "::ffff:127.0.0.1": "本机", "10.1.2.3": "内网", "192.168.1.1": "内网", "fc00::1": "内网", "100.91.195.96": "内网", "fe80::1%eth0": "链路本地", "0.0.0.0": "保留地址", "ff02::1": "链路本地", "not-ip": "未知"}
	r := new(Resolver)
	var wg sync.WaitGroup
	for ip, want := range cases {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if got := r.Lookup("/missing", []string{ip})[0]; got.Name != want || got.Code != "" {
				t.Errorf("%s: %+v", ip, got)
			}
		}()
	}
	wg.Wait()
}
func TestRealGeoData(t *testing.T) {
	path := os.Getenv("NPS_TEST_GEOIP")
	if path == "" {
		t.Skip("NPS_TEST_GEOIP not set")
	}
	r := new(Resolver)
	ips := []string{"172.105.149.160", "8.8.8.8", "223.5.5.5", "127.0.0.1"}
	got := r.Lookup(path, ips)
	for i, c := range got {
		t.Logf("%s: %s %s", ips[i], c.Code, c.Name)
	}
	if got[1].Code != "US" || got[2].Code != "CN" || got[3].Name != "本机" {
		t.Fatal(got)
	}
}
