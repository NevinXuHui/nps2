package accesslog

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestVisitorAgent(t *testing.T) {
	for _, tc := range []struct{ name, raw, os, browser string }{
		{"windows", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36", "Windows 10/11", "Chrome 130.0.0.0"},
		{"android", "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Mobile Safari/537.36", "Android 14", "Chrome 130.0.0.0"},
		{"ios", "Mozilla/5.0 (iPhone; CPU iPhone OS 17_6 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.6 Mobile/15E148 Safari/604.1", "iOS 17.6", "Safari 17.6"},
		{"empty", "", "", ""},
		{"oversized", strings.Repeat("x", 2049), "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			os, browser := visitorAgent(tc.raw)
			if os != tc.os || browser != tc.browser {
				t.Fatalf("got %q, %q", os, browser)
			}
		})
	}
}

func TestHTTPVisitorMetadataPersistenceAndPrivacy(t *testing.T) {
	root := t.TempDir()
	s, err := Open(root, nil, 30)
	if err != nil {
		t.Fatal(err)
	}
	SetDefault(s)
	t.Cleanup(func() { SetDefault(nil) })
	req := httptest.NewRequest("GET", "http://demo.test/", nil)
	raw := "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36 private-marker"
	req.Header.Set("User-Agent", raw)
	w, _, finish := HTTP(httptest.NewRecorder(), req, Record{})
	w.WriteHeader(200)
	finish()
	s.Close()
	reopened, err := Open(root, nil, 30)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	result, err := reopened.Query(context.Background(), Filter{})
	if err != nil || len(result.Rows) != 1 {
		t.Fatalf("result: %+v, %v", result, err)
	}
	row := result.Rows[0]
	if row.VisitorOS != "Windows 10/11" || row.VisitorBrowser != "Chrome 130.0.0.0" {
		t.Fatalf("metadata: %+v", row)
	}
	data, _ := json.Marshal(row)
	if strings.Contains(string(data), "private-marker") || strings.Contains(string(data), "Mozilla") {
		t.Fatal("raw User-Agent retained")
	}
}
