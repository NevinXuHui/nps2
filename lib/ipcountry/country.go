// Package ipcountry resolves source countries locally from the existing geoip.dat.
package ipcountry

import (
	"net/netip"
	"slices"
	"strings"
	"sync"

	"github.com/djylb/geomatch"
	"golang.org/x/text/language"
	"golang.org/x/text/language/display"
)

type Country struct {
	Code   string `json:"code,omitempty"`
	Name   string `json:"name"`
	Region string `json:"region,omitempty"`
	City   string `json:"city,omitempty"`
}

// Resolver keeps a prefix index until the file changes. It never makes network requests.
// The zero value is ready for use. A failed reload returns unknown rather than stale data.
type Resolver struct {
	mu           sync.Mutex
	geo          *geomatch.GeoData
	path         string
	generation   uint64
	loaded       bool
	prefixes     map[netip.Prefix]Country
	bits4, bits6 []int
	cities       [2]cityIndex
	cityCache    map[netip.Addr]Country
}

var unknown = Country{Name: "未知"}
var shared = netip.MustParsePrefix("100.64.0.0/10")

func special(ip netip.Addr) (Country, bool) {
	switch {
	case !ip.IsValid():
		return unknown, true
	case ip.IsLoopback():
		return Country{Name: "本机"}, true
	case ip.IsPrivate() || shared.Contains(ip):
		return Country{Name: "内网"}, true
	case ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast():
		return Country{Name: "链路本地"}, true
	case ip.IsUnspecified() || ip.IsMulticast():
		return Country{Name: "保留地址"}, true
	}
	return Country{}, false
}

// Lookup returns one country per IP. Historical records are resolved on read, so
// updating geoip.dat also refreshes their labels without rewriting audit data.
func (r *Resolver) Lookup(path string, ips []string) []Country {
	out := make([]Country, len(ips))
	addrs := make([]netip.Addr, len(ips))
	needsGeo := false
	for i, s := range ips {
		ip, _ := netip.ParseAddr(strings.TrimSpace(s))
		ip = ip.Unmap()
		ip = ip.WithZone("")
		if c, ok := special(ip); ok {
			out[i] = c
		} else {
			addrs[i] = ip
			needsGeo = true
			out[i] = unknown
		}
	}
	if !needsGeo {
		return out
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.geo == nil || r.path != path {
		r.geo = geomatch.NewGeoData(geomatch.GeoFiles{IP: path})
		r.path = path
		r.loaded = false
	}
	generation := r.geo.Check()
	if !r.loaded || r.generation != generation {
		r.rebuild()
	}
	r.reloadCities(path)
	for i, ip := range addrs {
		if !ip.IsValid() {
			continue
		}
		if cached, ok := r.cityCache[ip]; ok {
			out[i] = cached
			continue
		}
		bits := r.bits6
		if ip.Is4() {
			bits = r.bits4
		}
		for _, n := range bits {
			if c, ok := r.prefixes[netip.PrefixFrom(ip, n).Masked()]; ok {
				out[i] = c
				break
			}
		}
		family := 1
		if ip.Is4() {
			family = 0
		}
		if index := r.cities[family].searcher; index != nil {
			if region, err := index.Search(ip.AsSlice()); err == nil {
				out[i] = cityLocation(region, out[i])
			}
		}
		if len(r.cityCache) >= 4096 {
			clear(r.cityCache)
		}
		r.cityCache[ip] = out[i]
	}
	return out
}

func (r *Resolver) rebuild() {
	r.prefixes = make(map[netip.Prefix]Country)
	clear(r.cityCache)
	r.bits4 = nil
	r.bits6 = nil
	defer func() { r.loaded = true; r.generation = r.geo.Generation() }()
	codes, err := r.geo.IPCodes("")
	if err != nil {
		return
	}
	var seen4 [33]bool
	var seen6 [129]bool
	names := display.Regions(language.SimplifiedChinese)
	for _, code := range codes {
		if len(code) != 2 {
			continue
		}
		region, err := language.ParseRegion(code)
		if err != nil || !region.IsCountry() {
			continue
		}
		entry, err := r.geo.LoadIP("", code)
		if err != nil || entry.Inverse {
			continue
		}
		c := Country{Code: strings.ToUpper(code), Name: names.Name(region)}
		for _, p := range entry.Prefixes {
			p = p.Masked()
			if old, ok := r.prefixes[p]; ok && old.Code != c.Code {
				r.prefixes[p] = unknown
			} else {
				r.prefixes[p] = c
			}
			if p.Addr().Is4() {
				if !seen4[p.Bits()] {
					r.bits4 = append(r.bits4, p.Bits())
					seen4[p.Bits()] = true
				}
			} else {
				if !seen6[p.Bits()] {
					r.bits6 = append(r.bits6, p.Bits())
					seen6[p.Bits()] = true
				}
			}
		}
	}
	slices.Sort(r.bits4)
	r.bits4 = slices.Compact(r.bits4)
	slices.Reverse(r.bits4)
	slices.Sort(r.bits6)
	r.bits6 = slices.Compact(r.bits6)
	slices.Reverse(r.bits6)
}
