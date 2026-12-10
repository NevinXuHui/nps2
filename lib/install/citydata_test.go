package install

import (
	"crypto/sha1"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func cityTestData(version int) []byte {
	start := 256 + 256*256*8
	size := 14
	if version == 6 {
		size = 38
	}
	b := make([]byte, start+size)
	binary.LittleEndian.PutUint16(b, 3)
	binary.LittleEndian.PutUint16(b[2:], 1)
	binary.LittleEndian.PutUint32(b[8:], uint32(start))
	binary.LittleEndian.PutUint32(b[12:], uint32(start))
	binary.LittleEndian.PutUint16(b[16:], uint16(version))
	binary.LittleEndian.PutUint16(b[18:], 4)
	return b
}
func TestCityUpdateIntegrityAndNoRedownload(t *testing.T) {
	dir := t.TempDir()
	ipPath := filepath.Join(dir, "geoip.dat")
	v4, v6 := cityTestData(4), cityTestData(6)
	bad := false
	downloads := 0
	commit := strings.Repeat("1", 40)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/commits":
			json.NewEncoder(w).Encode([]any{map[string]any{"sha": commit, "commit": map[string]any{"committer": map[string]any{"date": "2026-10-14T02:12:21Z"}}}})
		case r.URL.Path == "/contents/data":
			rows := []map[string]any{}
			for name, data := range map[string][]byte{"ip2region_v4.xdb": v4, "ip2region_v6.xdb": v6} {
				blob := sha1.Sum(append([]byte(fmt.Sprintf("blob %d%c", len(data), 0)), data...))
				rows = append(rows, map[string]any{"name": name, "size": len(data), "sha": fmt.Sprintf("%x", blob)})
			}
			json.NewEncoder(w).Encode(rows)
		default:
			downloads++
			if bad {
				w.Write([]byte("corrupted"))
				return
			}
			if strings.HasSuffix(r.URL.Path, "ip2region_v4.xdb") {
				w.Write(v4)
			} else {
				w.Write(v6)
			}
		}
	}))
	defer srv.Close()
	c := &httpClient{verified: srv.Client()}
	first, err := updateCityData(c, ipPath, srv.URL, srv.URL)
	if err != nil || len(first.Updated) != 2 {
		t.Fatalf("first update: %+v %v", first, err)
	}
	before, err := os.ReadFile(filepath.Join(dir, "ip2region_v4.xdb"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := updateCityData(c, ipPath, srv.URL, srv.URL)
	if err != nil || len(second.Updated) != 0 || downloads != 2 {
		t.Fatalf("repeat update: %+v %v downloads=%d", second, err, downloads)
	}
	// A new published digest with a truncated response must preserve the installed file.
	v4 = append(v4, 0)
	bad = true
	if _, err = updateCityData(c, ipPath, srv.URL, srv.URL); err == nil {
		t.Fatal("accepted corrupted city database")
	}
	after, err := os.ReadFile(filepath.Join(dir, "ip2region_v4.xdb"))
	if err != nil || string(before) != string(after) {
		t.Fatal("failed download replaced the installed database")
	}
	if _, err = os.Stat(filepath.Join(dir, "ip2region_v4.xdb.download")); !os.IsNotExist(err) {
		t.Fatal("incomplete city database left behind")
	}
}
