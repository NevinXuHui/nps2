package acl

import (
	"errors"
	"fmt"
	"net/netip"
	"sort"
	"strings"
	"unicode"

	"github.com/djylb/geomatch"
	"github.com/djylb/nps/lib/ipcountry"
	"golang.org/x/text/language"
	"golang.org/x/text/language/display"
)

const cityPrefix = "geocity:"

var cityDB ipcountry.CityDatabase

type CityOption struct {
	Rule  string `json:"rule"`
	Label string `json:"label"`
}

type cityKey struct{ country, region, name string }

func (c cityKey) rule() string {
	return cityPrefix + c.country + "|" + c.region + "|" + c.name
}

func (c cityKey) label() string {
	country, _ := language.ParseRegion(c.country)
	label := display.Regions(language.SimplifiedChinese).Name(country)
	if c.region != "" && c.region != c.name {
		label += " · " + c.region
	}
	return label + " · " + c.name
}

func locationKey(loc ipcountry.Country) cityKey {
	return cityKey{loc.Code, loc.Region, loc.City}
}

func parseCityRule(line string) (cityKey, bool) {
	line = strings.TrimSpace(line)
	if len(line) < len(cityPrefix) || !strings.EqualFold(line[:len(cityPrefix)], cityPrefix) {
		return cityKey{}, false
	}
	fields := strings.Split(line[len(cityPrefix):], "|")
	if len(fields) != 3 || strings.ContainsFunc(line, unicode.IsControl) {
		return cityKey{}, false
	}
	country, region, city := strings.ToUpper(strings.TrimSpace(fields[0])), strings.TrimSpace(fields[1]), strings.TrimSpace(fields[2])
	parsed, err := language.ParseRegion(country)
	if len(country) != 2 || err != nil || !parsed.IsCountry() || city == "" {
		return cityKey{}, false
	}
	return cityKey{country, region, city}, true
}

func CityRuleLabel(rule string) (string, bool) {
	city, ok := parseCityRule(rule)
	if !ok {
		return "", false
	}
	return city.label(), true
}

func SearchCities(query string, limit int) ([]CityOption, error) {
	path, _, _ := GeoFiles()
	cities, ok := cityDB.Catalog(path)
	if !ok {
		return nil, errors.New("city database unavailable")
	}
	limit = min(max(limit, 1), 100)
	terms := strings.FieldsFunc(strings.ToLower(query), func(r rune) bool { return unicode.IsSpace(r) || r == '·' || r == '/' })
	out := make([]CityOption, 0, limit)
	seen := make(map[cityKey]bool)
	for _, loc := range cities {
		key := locationKey(loc)
		haystack := strings.ToLower(loc.Name + " " + loc.Code + " " + loc.Region + " " + loc.City + " " + loc.Name + loc.Region + loc.City)
		matches := true
		for _, term := range terms {
			if !strings.Contains(haystack, term) {
				matches = false
				break
			}
		}
		if matches && !seen[key] {
			seen[key] = true
			out = append(out, CityOption{Rule: key.rule(), Label: key.label()})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Label < out[j].Label || out[i].Label == out[j].Label && out[i].Rule < out[j].Rule
	})
	return out[:min(len(out), limit)], nil
}

// splitCities keeps line positions for geomatch diagnostics and validates the
// shared rule count across IP and city rules.
func splitCities(scope Scope, lines []string, validate bool) ([]string, map[cityKey]bool, geomatch.RuleErrors) {
	ipLines := append([]string(nil), lines...)
	var cities map[cityKey]bool
	var errs geomatch.RuleErrors
	var available map[cityKey]bool
	var dbOK bool
	count := 0
	for i, line := range lines {
		text := strings.TrimSpace(line)
		if text == "" || text[0] == '#' || text[0] == ';' {
			continue
		}
		count++
		if scope == ScopeUser && maxRules > 0 && count > maxRules {
			ipLines[i] = ""
			errs = append(errs, &geomatch.RuleError{Index: i, Rule: text, Err: fmt.Errorf("%w: more than %d rules", geomatch.ErrLimit, maxRules)})
			continue
		}
		if !strings.HasPrefix(strings.ToLower(text), cityPrefix) {
			continue
		}
		ipLines[i] = ""
		if cities == nil {
			cities = make(map[cityKey]bool)
		}
		key, ok := parseCityRule(text)
		var err error
		switch {
		case !ok:
			err = fmt.Errorf("%w: expected geocity:country|region|city", geomatch.ErrInvalidRule)
		case len(text) > maxRuleLen:
			err = fmt.Errorf("%w: more than %d bytes", geomatch.ErrLimit, maxRuleLen)
		case validate:
			if available == nil {
				available = make(map[cityKey]bool)
				path, _, _ := GeoFiles()
				locations, usable := cityDB.Catalog(path)
				dbOK = usable
				for _, loc := range locations {
					available[locationKey(loc)] = true
				}
			}
			if !dbOK {
				err = fmt.Errorf("%w: city database unavailable", geomatch.ErrGeoData)
			} else if !available[key] {
				err = fmt.Errorf("%w: city not found in database", geomatch.ErrGeoData)
			}
		}
		if err != nil {
			errs = append(errs, &geomatch.RuleError{Index: i, Rule: text, Err: err})
		} else {
			cities[key] = true
		}
	}
	return ipLines, cities, errs
}

type cityLookup struct {
	ip                  netip.Addr
	key                 cityKey
	searched, available bool
}

func (c *cityLookup) lookup() (cityKey, bool) {
	if !c.searched {
		path, _, _ := GeoFiles()
		loc, ok := cityDB.Lookup(path, c.ip)
		c.key, c.available, c.searched = locationKey(loc), ok, true
	}
	return c.key, c.available
}

// SourceDecision augments the existing address decision with a city rule or a database error.
type SourceDecision struct {
	geomatch.Decision
	CityRule            string
	DatabaseUnavailable bool
}

func (d SourceDecision) String() string {
	if !d.DatabaseUnavailable && d.CityRule == "" {
		return d.Decision.String()
	}
	message := "denied: city database unavailable"
	if d.CityRule != "" {
		message = "denied by " + d.CityRule
		if d.Allowed {
			message = "allowed by " + d.CityRule
		}
	}
	if d.Name != "" {
		message += " (" + d.Name + ")"
	}
	return message
}

func hasCities(levels ...*Source) bool {
	for _, level := range levels {
		if level != nil && (level.blackCities != nil || level.whiteCities != nil) {
			return true
		}
	}
	return false
}

func decideCities(addr string, lookup *cityLookup, names []string, levels ...*Source) SourceDecision {
	out := SourceDecision{Decision: geomatch.Decision{Allowed: true, Level: -1}}
	for i, level := range levels {
		if level == nil {
			continue
		}
		d := level.decideCity(addr, lookup)
		d.Level = i
		if i < len(names) {
			d.Name = names[i]
		}
		if !d.Allowed {
			return d
		}
		if d.Matched && out.Level < 0 {
			out = d
		}
	}
	return out
}

func (s *Source) decideCity(addr string, lookup *cityLookup) SourceDecision {
	policy := s.Policy()
	if s.blackCities == nil && s.whiteCities == nil {
		return SourceDecision{Decision: policy.Decide(addr)}
	}
	blackFirst := s.priority != geomatch.AllowFirst
	check := func(allow bool, ips *geomatch.Live, cities map[cityKey]bool) (SourceDecision, bool) {
		if rule, ok := ips.Matcher().Find(addr); ok {
			return SourceDecision{Decision: geomatch.Decision{Allowed: allow, Matched: true, Rule: rule}}, true
		}
		if len(cities) > 0 {
			city, usable := lookup.lookup()
			if !usable && !allow {
				return SourceDecision{DatabaseUnavailable: true}, true
			}
			if cities[city] {
				return SourceDecision{Decision: geomatch.Decision{Allowed: allow, Matched: true}, CityRule: city.rule()}, true
			}
		}
		return SourceDecision{}, false
	}
	for _, allow := range [2]bool{!blackFirst, blackFirst} {
		ips, cities := s.black, s.blackCities
		if allow {
			ips, cities = s.white, s.whiteCities
		}
		if d, matched := check(allow, ips, cities); matched {
			return d
		}
	}
	// A city list is set even when it contains only rejected entries.
	policy.Allow, policy.Deny = s.white, s.black
	if s.whiteCities != nil {
		policy.Allow = cityListMarker
	}
	if s.blackCities != nil {
		policy.Deny = cityListMarker
	}
	return SourceDecision{Decision: policy.Decide("")}
}

// The sentinel was compiled from an invalid rule, so it counts as a set
// list for default-policy evaluation but never matches an address.
var cityListMarker, _ = (geomatch.Compiler{Kinds: geomatch.IPKinds}).Compile([]string{"not-an-ip"})
