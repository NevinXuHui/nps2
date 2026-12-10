package accesslog

import (
	"strings"

	"github.com/mileusna/useragent"
)

// User-Agent is a visitor claim, not verified device identity. Retain only
// parsed labels, with a bounded input and no raw headers in the audit record.
func visitorAgent(raw string) (os, browser string) {
	if len(raw) > 2048 {
		return "", ""
	}
	ua := useragent.Parse(raw)
	os = strings.TrimSpace(ua.OS + " " + ua.OSVersion)
	if ua.OS == "" {
		os = ""
	} else if ua.OS == useragent.Windows {
		if ua.OSVersion == "10.0" {
			os = "Windows 10/11"
		} else if ua.OSVersion != "" {
			os = "Windows NT " + ua.OSVersion
		}
	}
	if ua.Name != "" {
		browser = strings.TrimSpace(ua.Name + " " + ua.Version)
	}
	return os, browser
}
