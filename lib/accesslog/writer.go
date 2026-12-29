package accesslog

import (
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// Rotate synchronously so Close releases all resources, including on reload.
type recordWriter struct {
	mu         sync.Mutex
	Filename   string
	MaxBackups int
	age        time.Duration
	file       *os.File
	size       int64
}

func newRecordWriter(path string, days int) (*recordWriter, error) {
	w := &recordWriter{Filename: path, MaxBackups: 7, age: time.Duration(days) * 24 * time.Hour}
	return w, w.open()
}
func (w *recordWriter) open() error {
	f, err := os.OpenFile(w.Filename, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return err
	}
	w.file = f
	w.size = info.Size()
	return nil
}
func (w *recordWriter) Write(p []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.size+int64(len(p)) > 10<<20 {
		if err := w.rotate(); err != nil {
			return err
		}
	}
	n, err := w.file.Write(p)
	w.size += int64(n)
	return err
}
func (w *recordWriter) Close() error  { w.mu.Lock(); defer w.mu.Unlock(); return w.file.Close() }
func (w *recordWriter) Rotate() error { w.mu.Lock(); defer w.mu.Unlock(); return w.rotate() }
func (w *recordWriter) rotate() error {
	dir := filepath.Dir(w.Filename)
	name := filepath.Join(dir, "access-"+time.Now().UTC().Format("2006-01-02T15-04-05.000000000")+".jsonl")
	if err := os.Rename(w.Filename, name); err != nil {
		return err
	}
	old := w.file
	if err := w.open(); err != nil {
		_ = os.Rename(name, w.Filename)
		return err
	}
	old.Close()
	backups, err := filepath.Glob(filepath.Join(dir, "access-*.jsonl"))
	if err != nil {
		return err
	}
	sort.Sort(sort.Reverse(sort.StringSlice(backups)))
	for i, path := range backups {
		info, err := os.Stat(path)
		if err != nil {
			continue
		}
		if i >= w.MaxBackups || w.age > 0 && time.Since(info.ModTime()) > w.age {
			if err = os.Remove(path); err != nil {
				return err
			}
		}
	}
	return nil
}
