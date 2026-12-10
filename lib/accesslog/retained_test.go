package accesslog

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRetainedCacheAfterRotationCleanup(t *testing.T) {
	s := testStore(t)
	s.writer.MaxBackups = 1
	for i := 0; i < 3; i++ {
		s.save(Record{ID: fmt.Sprint(i), State: "error", Error: "timeout", StartedAt: time.Now().UTC()})
		if i < 2 {
			if err := s.writer.Rotate(); err != nil {
				t.Fatal(err)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	var paths []string
	for i := 0; i < 100; i++ {
		paths, _ = filepath.Glob(filepath.Join(filepath.Dir(s.writer.Filename), "access*.jsonl"))
		if len(paths) == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	disk := map[string]bool{}
	for _, p := range paths {
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(string(b), "\n") {
			var r Record
			if json.Unmarshal([]byte(line), &r) == nil {
				disk[r.ID] = true
			}
		}
	}
	got, err := s.FailureSummary(context.Background(), Filter{})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("retained files=%d disk records=%d cached records=%d summary records=%d", len(paths), len(disk), len(s.recent), got.RecordTotal)
	if got.RecordTotal != len(disk) {
		t.Fatalf("summary includes records already deleted by rotation: got %d want %d", got.RecordTotal, len(disk))
	}
}
