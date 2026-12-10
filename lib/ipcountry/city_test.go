package ipcountry

import (
	"encoding/binary"
	"encoding/json"
	"net/netip"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// One explicitly encoded segment keeps the fixture independent of the reader.
func cityFixture(ip, region string) []byte {
	a := netip.MustParseAddr(ip)
	size := 14
	version := 4
	if a.Is6() {
		size = 38
		version = 6
	}
	start := 256 + 256*256*8
	b := make([]byte, start+size+len(region))
	binary.LittleEndian.PutUint16(b[0:], 3)
	binary.LittleEndian.PutUint16(b[2:], 1)
	binary.LittleEndian.PutUint32(b[8:], uint32(start))
	binary.LittleEndian.PutUint32(b[12:], uint32(start))
	binary.LittleEndian.PutUint16(b[16:], uint16(version))
	binary.LittleEndian.PutUint16(b[18:], 4)
	ipBytes := a.AsSlice()
	idx := 256 + (int(ipBytes[0])*256+int(ipBytes[1]))*8
	binary.LittleEndian.PutUint32(b[idx:], uint32(start))
	binary.LittleEndian.PutUint32(b[idx+4:], uint32(start))
	if a.Is4() {
		for i := 0; i < 4; i++ {
			b[start+i] = ipBytes[3-i]
			b[start+4+i] = ipBytes[3-i]
		}
	} else {
		copy(b[start:], ipBytes)
		copy(b[start+16:], ipBytes)
	}
	binary.LittleEndian.PutUint16(b[start+2*len(ipBytes):], uint16(len(region)))
	binary.LittleEndian.PutUint32(b[start+2*len(ipBytes)+2:], uint32(start+size))
	copy(b[start+size:], region)
	return b
}
func requireLocation(t *testing.T, r *Resolver, path, ip, code, name, region, city string) {
	t.Helper()
	got := r.Lookup(path, []string{ip})[0]
	data, err := json.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]string
	if err = json.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}
	if got.Code != code || got.Name != name || fields["region"] != region || fields["city"] != city {
		t.Fatalf("%s: got=%s want=%s/%s/%s/%s", ip, data, code, name, region, city)
	}
}
func TestCityLookupReloadAndFallback(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "geoip.dat")
	if err := os.WriteFile(path, entry("CN", "223.5.5.0/24"), 0600); err != nil {
		t.Fatal(err)
	}
	v4 := filepath.Join(dir, "ip2region_v4.xdb")
	v6 := filepath.Join(dir, "ip2region_v6.xdb")
	if err := os.WriteFile(v4, cityFixture("223.5.5.5", "中国|浙江省|杭州市|电信|CN"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(v6, cityFixture("240e::1", "中国|广东省|深圳市|电信|CN"), 0600); err != nil {
		t.Fatal(err)
	}
	r := new(Resolver)
	requireLocation(t, r, path, "223.5.5.5", "CN", "中国", "浙江省", "杭州市")
	requireLocation(t, r, path, "::ffff:223.5.5.5", "CN", "中国", "浙江省", "杭州市")
	requireLocation(t, r, path, "240e::1", "CN", "中国", "广东省", "深圳市")
	requireLocation(t, r, path, "223.5.5.6", "CN", "中国", "", "")
	requireLocation(t, r, path, "127.0.0.1", "", "本机", "", "")
	if err := os.WriteFile(v4+".next", cityFixture("223.5.5.5", "中国|浙江省|宁波市|0|CN"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(v4+".next", v4); err != nil {
		t.Fatal(err)
	}
	requireLocation(t, r, path, "223.5.5.5", "CN", "中国", "浙江省", "宁波市")
	// A broken replacement must neither panic nor retain a stale city.
	if err := os.WriteFile(v4, []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}
	requireLocation(t, r, path, "223.5.5.5", "CN", "中国", "", "")
	if err := os.Remove(v6); err != nil {
		t.Fatal(err)
	}
	requireLocation(t, r, path, "240e::1", "", "未知", "", "")
}
func TestCityLookupConcurrent(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "geoip.dat")
	if err := os.WriteFile(filepath.Join(dir, "ip2region_v4.xdb"), cityFixture("8.8.8.8", "United States|California|Mountain View|Google|US"), 0600); err != nil {
		t.Fatal(err)
	}
	r := new(Resolver)
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() { requireLocation(t, r, path, "8.8.8.8", "US", "美国", "California", "Mountain View") })
	}
	wg.Wait()
}

func TestRealCityData(t *testing.T) {
	dir := os.Getenv("NPS_TEST_CITY_DIR")
	if dir == "" {
		t.Skip("NPS_TEST_CITY_DIR not set")
	}
	r := new(Resolver)
	ips := []string{"223.5.5.5", "114.114.114.114", "240e:3b7:3272:d8d0:db09:c067:8d59:539e", "8.8.8.8"}
	got := r.Lookup(filepath.Join(dir, "geoip.dat"), ips)
	for i, c := range got {
		t.Logf("%s: %s %s %s %s", ips[i], c.Code, c.Name, c.Region, c.City)
	}
	if got[0].Code != "CN" || got[0].City == "" || got[2].Code != "CN" || got[2].City == "" || got[3].Code != "US" {
		t.Fatal(got)
	}
}
func BenchmarkCityLookupWarmBatch(b *testing.B) {
	dir := b.TempDir()
	path := filepath.Join(dir, "geoip.dat")
	if err := os.WriteFile(filepath.Join(dir, "ip2region_v4.xdb"), cityFixture("223.5.5.5", "中国|浙江省|杭州市|电信|CN"), 0600); err != nil {
		b.Fatal(err)
	}
	r := new(Resolver)
	ips := make([]string, 200)
	for i := range ips {
		ips[i] = "223.5.5.5"
	}
	r.Lookup(path, ips)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		r.Lookup(path, ips)
	}
}

func TestCityLookupFinalVectorSentinel(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "geoip.dat")
	data := cityFixture("255.255.255.254", "中国|上海市|上海市|0|CN")
	last := 256 + (255*256+255)*8
	// Official files use one-past-the-last-segment as the final vector's end.
	binary.LittleEndian.PutUint32(data[last+4:], uint32(256+256*256*8+14))
	if err := os.WriteFile(filepath.Join(dir, "ip2region_v4.xdb"), data, 0600); err != nil {
		t.Fatal(err)
	}
	r := new(Resolver)
	requireLocation(t, r, path, "255.255.255.254", "CN", "中国", "上海市", "")
	requireLocation(t, r, path, "255.255.255.255", "", "未知", "", "")
}
