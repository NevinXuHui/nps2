package service

import (
	"errors"
	"google.golang.org/protobuf/encoding/protowire"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/djylb/nps/lib/model"

	"github.com/djylb/nps/lib/acl"
)

func TestAccessListInputValidate(t *testing.T) {
	v, err := AccessListInput{Priority: 1, Black: "1.2.3.4\r\n\r\n10.1.2.3/8", White: "geoip:private\n# note"}.validate(acl.ScopeUser)
	if err != nil {
		t.Fatal(err)
	}
	l := new(model.SourceLists)
	v.applyTo(l, "test")
	if l.IpListPriority != acl.AllowFirst || !slices.Equal(l.BlackIpList, []string{"1.2.3.4", "10.0.0.0/8"}) || !slices.Equal(l.WhiteIpList, []string{"geoip:private"}) {
		t.Fatalf("lists = %+v", l)
	}

	_, err = AccessListInput{White: "1.2.3.4\nexample.com"}.validate(acl.ScopeUser)
	if !errors.Is(err, ErrInvalidAccessList) || !strings.Contains(err.Error(), "whitelist") || !strings.Contains(err.Error(), "line 2") {
		t.Fatalf("err = %v, want the whitelist line 2 rejected", err)
	}
}

func TestGeoIPSourceListValidation(t *testing.T) {
	oldIP, oldSite, oldASN := acl.GeoFiles()
	t.Cleanup(func() { acl.SetGeoData(oldIP, oldSite, oldASN) })
	path := filepath.Join(t.TempDir(), "geoip.dat")
	acl.SetGeoData(path, "", "")
	input := AccessListInput{White: "geoip:private\ngeoip:hk"}
	if _, err := input.validate(acl.ScopeGlobal); !errors.Is(err, ErrInvalidAccessList) || !strings.Contains(err.Error(), `line 2 "geoip:hk"`) || !strings.Contains(err.Error(), "whitelist") {
		t.Fatalf("missing database: got %v, want an error for whitelist line 2", err)
	}

	field := func(b []byte, n protowire.Number, v []byte) []byte {
		return protowire.AppendBytes(protowire.AppendTag(b, n, protowire.BytesType), v)
	}
	entry := field(nil, 1, []byte("HK"))
	for _, p := range []string{"192.0.2.0/24", "2001:db8:1::/48"} {
		prefix := netip.MustParsePrefix(p)
		cidr := field(nil, 1, prefix.Addr().AsSlice())
		cidr = protowire.AppendVarint(protowire.AppendTag(cidr, 2, protowire.VarintType), uint64(prefix.Bits()))
		entry = field(entry, 2, cidr)
	}
	if err := os.WriteFile(path, field(nil, 1, entry), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := (AccessListInput{Black: "geoip:zz"}).validate(acl.ScopeUser); !errors.Is(err, ErrInvalidAccessList) || !strings.Contains(err.Error(), "blacklist") {
		t.Fatalf("unknown code: got %v, want a blacklist error", err)
	}
	for _, tc := range []struct {
		name  string
		input AccessListInput
		allow bool
	}{
		{"whitelist", input, true},
		{"blacklist", AccessListInput{Black: "geoip:hk"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lists, err := tc.input.validate(acl.ScopeGlobal)
			if err != nil {
				t.Fatal(err)
			}
			g := new(model.Glob)
			lists.applyTo(&g.SourceLists, "test")
			for addr, want := range map[string]bool{
				"192.0.2.1:443":       tc.allow,
				"[2001:db8:1::1]:443": tc.allow,
				"8.8.8.8:443":         !tc.allow,
			} {
				if got := acl.AllowsString(addr, g.SourceACL(), nil, nil); got != want {
					t.Errorf("%s: allowed = %t, want %t", addr, got, want)
				}
			}
		})
	}
}

func TestNormalizeDestRules(t *testing.T) {
	got, err := normalizeDestRules("full:Example.com\n*.a.com\nads")
	if err != nil || got != "full:example.com\n*.a.com\nads" {
		t.Fatalf("normalizeDestRules = %q, %v", got, err)
	}
	if _, err := normalizeDestRules("regexp:("); !errors.Is(err, ErrInvalidAccessList) {
		t.Fatalf("invalid regexp: err = %v", err)
	}
}
