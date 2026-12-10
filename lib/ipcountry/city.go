package ipcountry

import (
	"encoding/binary"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"strings"

	"github.com/lionsoul2014/ip2region/binding/golang/xdb"
	"golang.org/x/text/language"
	"golang.org/x/text/language/display"
)

const maxCityFileSize = 64 << 20

type cityIndex struct {
	path      string
	info      os.FileInfo
	searcher  *xdb.Searcher
	locations []Country
}

// CityPaths keeps city databases alongside the configured country database.
func CityPaths(countryPath string) (string, string) {
	dir := filepath.Dir(countryPath)
	return filepath.Join(dir, "ip2region_v4.xdb"), filepath.Join(dir, "ip2region_v6.xdb")
}

// ValidateCityData checks all pointers before handing a memory buffer to xdb.
// The upstream memory searcher assumes its file is valid and can otherwise panic.
func ValidateCityData(data []byte, ipv6 bool) error {
	const first = 256 + 256*256*8
	if len(data) < first || len(data) > maxCityFileSize {
		return fmt.Errorf("invalid city database size: %d", len(data))
	}
	header, err := xdb.LoadHeaderFromBuff(data)
	if err != nil {
		return err
	}
	version, err := xdb.VersionFromHeader(header)
	if err != nil {
		return err
	}
	if (version.Id == 6) != ipv6 || header.IndexPolicy != xdb.VectorIndexPolicy || (header.Version == 3 && header.RuntimePtrBytes != 4) {
		return fmt.Errorf("unsupported city database header")
	}
	start, end, step := uint64(header.StartIndexPtr), uint64(header.EndIndexPtr), uint64(version.SegmentIndexSize)
	if start < first || end < start || (end-start)%step != 0 || end+step > uint64(len(data)) {
		return fmt.Errorf("invalid city segment index")
	}
	for i := 256; i < first; i += 8 {
		lo, hi := uint64(binary.LittleEndian.Uint32(data[i:])), uint64(binary.LittleEndian.Uint32(data[i+4:]))
		if lo == 0 && hi == 0 {
			continue
		}
		if lo < start || lo > end || hi < lo || hi > end+step || (lo-start)%step != 0 || (hi-start)%step != 0 {
			return fmt.Errorf("invalid city vector index")
		}
	}
	for i := start; i <= end; i += step {
		offset := i + uint64(2*version.Bytes)
		size := uint64(binary.LittleEndian.Uint16(data[offset:]))
		ptr := uint64(binary.LittleEndian.Uint32(data[offset+2:]))
		if ptr+size > uint64(len(data)) {
			return fmt.Errorf("invalid city region pointer")
		}
	}
	return nil
}

func (r *Resolver) reloadCities(countryPath string) {
	if r.cityCache == nil {
		r.cityCache = make(map[netip.Addr]Country)
	}
	v4, v6 := CityPaths(countryPath)
	for i, path := range []string{v4, v6} {
		index := &r.cities[i]
		info, err := os.Stat(path)
		same := err == nil && index.info != nil && os.SameFile(info, index.info) && info.Size() == index.info.Size() && info.ModTime().Equal(index.info.ModTime())
		if index.path == path && ((err != nil && index.info == nil) || same) {
			continue
		}
		clear(r.cityCache)
		*index = cityIndex{path: path, info: info}
		if err != nil || info.Size() > maxCityFileSize {
			continue
		}
		data, err := os.ReadFile(path)
		if err != nil || ValidateCityData(data, i == 1) != nil {
			continue
		}
		index.searcher = newCitySearcher(data, i == 1)
	}
}

func newCitySearcher(data []byte, ipv6 bool) *xdb.Searcher {
	// Official files allow the final vector to end one segment past the
	// index. Clamp this sentinel in our private buffer so a gap never
	// lets the upstream reader interpret region bytes as an index.
	header, _ := xdb.LoadHeaderFromBuff(data)
	for offset := 256; offset < 256+256*256*8; offset += 8 {
		if binary.LittleEndian.Uint32(data[offset+4:]) > header.EndIndexPtr {
			binary.LittleEndian.PutUint32(data[offset+4:], header.EndIndexPtr)
		}
	}
	version := xdb.IPv4
	if ipv6 {
		version = xdb.IPv6
	}
	searcher, _ := xdb.NewWithBuffer(version, data)
	return searcher
}

func cityLocation(raw string, fallback Country) Country {
	loc := parseCityLocation(raw, fallback)
	if loc.City == loc.Region {
		loc.City = ""
	}
	return loc
}

func parseCityLocation(raw string, fallback Country) Country {
	fields := strings.Split(raw, "|")
	if len(fields) < 5 {
		return fallback
	}
	clean := func(v string) string {
		v = strings.TrimSpace(v)
		switch strings.ToLower(v) {
		case "0", "unknown", "未知", "n/a":
			return ""
		}
		return v
	}
	code := strings.ToUpper(clean(fields[len(fields)-1]))
	if len(code) == 2 {
		region, err := language.ParseRegion(code)
		if err == nil && region.IsCountry() {
			fallback.Code = code
			fallback.Name = display.Regions(language.SimplifiedChinese).Name(region)
		}
		fallback.Region = clean(fields[1])
		fallback.City = clean(fields[2])
	} else {
		// Legacy xdb records use country|area|province|city|ISP.
		fallback.Region = clean(fields[2])
		fallback.City = clean(fields[3])
	}
	if fallback.Region == fallback.Name {
		fallback.Region = ""
	}
	if fallback.City == fallback.Name {
		fallback.City = ""
	}
	return fallback
}
