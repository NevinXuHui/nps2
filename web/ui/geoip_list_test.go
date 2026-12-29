package ui

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/djylb/nps/lib/acl"
	"google.golang.org/protobuf/encoding/protowire"
)

func TestGeoIPPickerRendering(t *testing.T) {
	oldIP, oldSite, oldASN := acl.GeoFiles()
	t.Cleanup(func() { acl.SetGeoData(oldIP, oldSite, oldASN) })
	path := filepath.Join(t.TempDir(), "geoip.dat")
	acl.SetGeoData(path, "", "")
	SetRoot(filepath.Join("..", "views"))
	t.Cleanup(func() { SetRoot("") })
	page := &Page{Template: "global/index.html", Data: map[string]interface{}{
		"globalBlackIpList":    "geoip:CN\n10.0.0.0/8\ngeoip:!us\ngeoip:hk",
		"globalWhiteIpList":    "geoip:us\ngeoip:private",
		"globalIpListPriority": 0,
	}}
	check := func(want ...string) string {
		t.Helper()
		body, err := RenderToString(page)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range want {
			if !strings.Contains(body, s) {
				t.Errorf("%s: missing %q", page.Template, s)
			}
		}
		return body
	}
	check(`langtag="info-geoip-picker-unavailable"`, "geoip:CN\n10.0.0.0/8\ngeoip:!us\ngeoip:hk</textarea>")

	field := func(b []byte, n protowire.Number, v []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(b, n, protowire.BytesType), v)
	}
	var data []byte
	for _, code := range []string{"CN", "US", "PRIVATE"} {
		cidr := field(nil, 1, []byte{192, 0, 2, 0})
		cidr = protowire.AppendVarint(protowire.AppendTag(cidr, 2, protowire.VarintType), 24)
		data = field(data, 1, field(field(nil, 1, []byte(code)), 2, cidr))
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	body := check(`data-geoip-for="globalBlackIpList"`, `data-geoip-for="globalWhiteIpList"`,
		`value="geoip:cn" selected`, `value="geoip:us" selected`, "10.0.0.0/8\ngeoip:!us\ngeoip:hk</textarea>", "geoip:private</textarea>")
	if strings.Contains(body, `value="geoip:private"`) || strings.Count(body, " selected>") != 2 {
		t.Error("picker should select only supported positive country rules in their respective lists")
	}
}

func TestCityPickerPreservesExistingRules(t *testing.T) {
	oldIP, oldSite, oldASN := acl.GeoFiles()
	t.Cleanup(func() { acl.SetGeoData(oldIP, oldSite, oldASN) })
	acl.SetGeoData(filepath.Join(t.TempDir(), "missing.dat"), "", "")
	SetRoot(filepath.Join("..", "views"))
	t.Cleanup(func() { SetRoot("") })
	body, err := RenderToString(&Page{Template: "global/index.html", Data: map[string]interface{}{
		"globalBlackIpList":    "geocity:CN|浙江省|宁波市",
		"globalWhiteIpList":    "geocity:CN|浙江省|杭州市\n10.0.0.0/8",
		"globalIpListPriority": 0,
	}})
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`data-city-picker`,
		`data-geoip-for="globalBlackIpList"`,
		`data-geoip-for="globalWhiteIpList"`,
		`value="geocity:CN|浙江省|杭州市" selected`,
		`value="geocity:CN|浙江省|宁波市" selected`,
		"10.0.0.0/8</textarea>",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("city picker missing %q", want)
		}
	}
}
