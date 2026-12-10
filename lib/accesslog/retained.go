package accesslog

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"sort"
	"time"
)

type retainedFile struct {
	file     *os.File
	size     int64
	modified time.Time
}

// retainedRecords fixes file descriptors and lengths while writes/rotation are
// locked, then scans outside the lock so connection completion can proceed.
// Open descriptors remain readable if lumberjack renames/removes a backup.
func (s *Store) retainedRecords(ctx context.Context) (map[string]Record, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var files []retainedFile
	defer func() {
		for _, f := range files {
			f.file.Close()
		}
	}()
	cached := make(map[string]Record)
	active := make(map[string]Record)
	err := func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		for id, r := range s.recent {
			cached[id] = r
		}
		for id, a := range s.active {
			active[id] = a.Snapshot()
		}
		if s.writer == nil {
			return nil
		}
		paths, err := filepath.Glob(filepath.Join(filepath.Dir(s.writer.Filename), "access*.jsonl"))
		if err != nil {
			return err
		}
		for _, path := range paths {
			file, err := os.Open(path)
			if os.IsNotExist(err) {
				continue
			} // Retention may remove a backup concurrently.
			if err != nil {
				return err
			}
			info, err := file.Stat()
			if err != nil {
				file.Close()
				return err
			}
			files = append(files, retainedFile{file: file, size: info.Size(), modified: info.ModTime()})
		}
		sort.Slice(files, func(i, j int) bool {
			a, b := files[i], files[j]
			// The live file is the last stream even when timestamps tie.
			if a.file.Name() == s.writer.Filename {
				return false
			}
			if b.file.Name() == s.writer.Filename {
				return true
			}
			if a.modified.Equal(b.modified) {
				return a.file.Name() < b.file.Name()
			}
			return a.modified.Before(b.modified)
		})
		return nil
	}()
	if err != nil {
		return nil, err
	}
	all := make(map[string]Record)
	for _, file := range files {
		scan := bufio.NewScanner(io.NewSectionReader(file.file, 0, file.size))
		scan.Buffer(make([]byte, 4096), 128<<10)
		for scan.Scan() {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			var r Record
			if json.Unmarshal(scan.Bytes(), &r) == nil {
				all[r.ID] = r
			}
		}
		if err := scan.Err(); err != nil {
			return nil, err
		}
	}
	// Apply recovery/final snapshots only within the retained disk ID set.
	// Rotation cleanup may have removed IDs still present in the recent index.
	for id, r := range cached {
		if _, retained := all[id]; retained {
			all[id] = r
		}
	}
	for id, r := range all {
		if r.State == "active" {
			if _, live := active[id]; !live {
				r.State = "interrupted"
				r.Error = "server restarted before connection completed"
				all[id] = r
			}
		}
	}
	for id, r := range active {
		all[id] = r
	}
	return all, nil
}
