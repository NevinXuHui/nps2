package acl

import (
	"encoding/binary"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
)

func TestCitySourceMixedRules(t *testing.T) {
	oldIP, oldSite, oldASN := GeoFiles()
	t.Cleanup(func() { SetGeoData(oldIP, oldSite, oldASN) })
	path := filepath.Join(t.TempDir(), "geoip.dat")
	SetGeoData(path, "", "")
	writeCityFixture(t, filepath.Join(filepath.Dir(path), "ip2region_v4.xdb"), "8.1.1.1")
	writeCityFixture(t, filepath.Join(filepath.Dir(path), "ip2region_v6.xdb"), "2001:db8::1")
	const city = "geocity:CN|浙江省|杭州市"
	white, err := ValidateSource(ScopeUser, []string{city, "10.0.0.0/8"})
	if err != nil {
		t.Fatal(err)
	}
	for _, priority := range []int{DenyFirst, AllowFirst} {
		policy, err := CompileSource(ScopeUser, priority, []string{"8.1.1.0/24"}, white, nil)
		if err != nil {
			t.Fatal(err)
		}
		for addr, want := range map[string]bool{
			"8.1.1.1:80":          priority == AllowFirst,
			"[::ffff:8.1.1.1]:80": priority == AllowFirst,
			"[2001:db8::1]:80":    true,
			"10.1.1.1:80":         true,
			"8.8.8.8:80":          priority == AllowFirst,
		} {
			if got := AllowsString(addr, nil, nil, policy); got != want {
				t.Errorf("priority %d: %s allowed = %t, want %t", priority, addr, got, want)
			}
		}
	}
	SetGeoData(filepath.Join(t.TempDir(), "geoip.dat"), "", "")
	black, err := CompileSource(ScopeUser, DenyFirst, []string{city}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if DecideString("8.8.8.8:80", nil, nil, nil, black).Allowed {
		t.Fatal("city blacklist allowed a source when its city database was missing")
	}
}

func writeCityFixture(t *testing.T, path, ip string) {
	t.Helper()
	addr := netip.MustParseAddr(ip)
	region := []byte("中国|浙江省|杭州市|电信|CN")
	const start = 256 + 256*256*8
	ipBytes := addr.AsSlice()
	size := 2*len(ipBytes) + 6
	data := make([]byte, start+size+len(region))
	binary.LittleEndian.PutUint16(data, 3)
	binary.LittleEndian.PutUint16(data[2:], 1)
	binary.LittleEndian.PutUint32(data[8:], start)
	binary.LittleEndian.PutUint32(data[12:], start)
	binary.LittleEndian.PutUint16(data[18:], 4)
	version := 6
	if addr.Is4() {
		version = 4
		ipBytes[0], ipBytes[1], ipBytes[2], ipBytes[3] = ipBytes[3], ipBytes[2], ipBytes[1], ipBytes[0]
	}
	binary.LittleEndian.PutUint16(data[16:], uint16(version))
	prefix := addr.AsSlice()
	idx := 256 + (int(prefix[0])*256+int(prefix[1]))*8
	binary.LittleEndian.PutUint32(data[idx:], start)
	binary.LittleEndian.PutUint32(data[idx+4:], start)
	copy(data[start:], ipBytes)
	copy(data[start+len(ipBytes):], ipBytes)
	binary.LittleEndian.PutUint16(data[start+size-6:], uint16(len(region)))
	binary.LittleEndian.PutUint32(data[start+size-4:], uint32(start+size))
	copy(data[start+size:], region)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}

func TestHangzhouSourceRules(t *testing.T) {
	dir := os.Getenv("NPS_TEST_CITY_DIR")
	if dir == "" {
		t.Skip("NPS_TEST_CITY_DIR not set")
	}
	oldIP, oldSite, oldASN := GeoFiles()
	t.Cleanup(func() { SetGeoData(oldIP, oldSite, oldASN) })
	SetGeoData(filepath.Join(dir, "geoip.dat"), "", "")
	const rule = "geocity:CN|浙江省|杭州市"
	cities, err := SearchCities("浙江省 杭州", 10)
	if err != nil || len(cities) != 1 || cities[0].Rule != rule {
		t.Fatalf("cities=%v, err=%v", cities, err)
	}
	if _, err := ValidateSource(ScopeUser, []string{rule, "geocity:CN|浙江省|不存在市"}); err == nil {
		t.Fatal("unknown city accepted")
	}
	white, err := CompileSource(ScopeUser, DenyFirst, nil, []string{rule}, nil)
	if err != nil {
		t.Fatal(err)
	}
	black, err := CompileSource(ScopeUser, DenyFirst, []string{rule}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	addr := &net.TCPAddr{IP: net.ParseIP("223.5.5.5"), Port: 123}
	if !Allows(addr, nil, nil, white) || Allows(addr, nil, nil, black) || Allows(addr, black, nil, white) {
		t.Fatal("Hangzhou address did not follow city and level rules")
	}
	for _, ip := range []string{"8.8.8.8", "114.114.114.114", "[2001:4860:4860::8888]:443", "127.0.0.1"} {
		if AllowsString(ip, nil, nil, white) {
			t.Errorf("unexpected allow: %s", ip)
		}
	}
	if d := Decide(addr, []string{"global", "client", "tunnel"}, nil, nil, black); d.Allowed || d.Name != "tunnel" || !d.Matched {
		t.Fatalf("wrong decision: %+v", d)
	}
}
