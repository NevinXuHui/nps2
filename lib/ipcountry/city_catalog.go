package ipcountry

import (
	"encoding/binary"
	"net/netip"
	"os"
	"sync"
	"time"

	"github.com/lionsoul2014/ip2region/binding/golang/xdb"
)

// CityDatabase provides a shared catalog and source-IP lookup from the two city files.
type CityDatabase struct {
	mu       sync.Mutex
	path     string
	checked  time.Time
	families [2]cityIndex
	cities   []Country
}

func (db *CityDatabase) refresh(path string) {
	if db.path == path && time.Since(db.checked) < time.Second {
		return
	}
	changed := db.path != path
	db.path, db.checked = path, time.Now()
	v4, v6 := CityPaths(path)
	updated := changed
	for i, p := range []string{v4, v6} {
		index := &db.families[i]
		info, err := os.Stat(p)
		if !changed && index.path == p && sameCityFile(info, index.info) {
			continue
		}
		updated = true
		*index = cityIndex{path: p, info: info}
		if err != nil || info.Size() > maxCityFileSize {
			continue
		}
		data, err := os.ReadFile(p)
		if err != nil || ValidateCityData(data, i == 1) != nil {
			continue
		}
		index.searcher = newCitySearcher(data, i == 1)
		index.locations = cityLocations(data)
	}
	if updated {
		db.cities = nil
		for _, family := range db.families {
			db.cities = append(db.cities, family.locations...)
		}
	}
}

func sameCityFile(a, b os.FileInfo) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return os.SameFile(a, b) && a.Size() == b.Size() && a.ModTime().Equal(b.ModTime())
}

func cityLocations(data []byte) []Country {
	header, _ := xdb.LoadHeaderFromBuff(data)
	version, _ := xdb.VersionFromHeader(header)
	seen := make(map[uint32]struct{})
	locations := make(map[Country]struct{})
	for i := int(header.StartIndexPtr); i <= int(header.EndIndexPtr); i += version.SegmentIndexSize {
		offset := i + 2*version.Bytes
		size := int(binary.LittleEndian.Uint16(data[offset:]))
		ptr := binary.LittleEndian.Uint32(data[offset+2:])
		if _, ok := seen[ptr]; ok {
			continue
		}
		seen[ptr] = struct{}{}
		loc := parseCityLocation(string(data[int(ptr):int(ptr)+size]), Country{})
		if loc.Code != "" && loc.City != "" {
			locations[loc] = struct{}{}
		}
	}
	out := make([]Country, 0, len(locations))
	for loc := range locations {
		out = append(out, loc)
	}
	return out
}

// Catalog returns an immutable snapshot of locations and whether a city file is usable.
func (db *CityDatabase) Catalog(path string) ([]Country, bool) {
	db.mu.Lock()
	defer db.mu.Unlock()
	db.refresh(path)
	return db.cities, db.families[0].searcher != nil || db.families[1].searcher != nil
}

// Lookup resolves one source IP. The boolean reports whether its address family has a usable database.
func (db *CityDatabase) Lookup(path string, ip netip.Addr) (Country, bool) {
	ip = ip.Unmap().WithZone("")
	if _, ok := special(ip); ok {
		return Country{}, true
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	db.refresh(path)
	i := 0
	if ip.Is6() {
		i = 1
	}
	searcher := db.families[i].searcher
	if searcher == nil {
		return Country{}, false
	}
	raw, err := searcher.Search(ip.AsSlice())
	if err != nil {
		return Country{}, false
	}
	return parseCityLocation(raw, Country{}), true
}
