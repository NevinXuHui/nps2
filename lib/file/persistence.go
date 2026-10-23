package file

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/djylb/nps/lib/rate"
)

// Persistence stores the same durable fields as JSON files, without moving
// live connections, rate limiters or locks into the database.
type Persistence interface {
	Load(kind string) ([]byte, error)
	Save(kind string, data []byte) error
}

var persistence Persistence

// SetPersistence must be called during startup, before GetDb or any worker.
func SetPersistence(p Persistence) { persistence = p }

func (s *JsonDb) loadObjects(path string, t interface{}, f func(interface{})) {
	if persistence == nil {
		loadSyncMapFromFile(path, t, f)
		return
	}
	kind := fileKind(path)
	b, err := persistence.Load(kind)
	if err == nil {
		err = loadJsonFile(b, t, f)
	}
	if err != nil {
		panic(fmt.Errorf("load %s from database: %w", kind, err))
	}
}

func (s *JsonDb) storeObjects(m *sync.Map, path string) error {
	if persistence == nil {
		return storeSyncMapToFile(m, path)
	}
	var b bytes.Buffer
	w := bufio.NewWriter(&b)
	if err := writeSyncMap(w, m); err != nil {
		return err
	}
	if err := w.Flush(); err != nil {
		return err
	}
	return persistence.Save(fileKind(path), b.Bytes())
}

func fileKind(path string) string { return filepath.Base(path[:len(path)-len(filepath.Ext(path))]) }

func (s *JsonDb) loadGlobal(f func(string)) {
	if persistence == nil {
		loadSyncMapFromFileWithSingleJson(s.GlobalFilePath, f)
		return
	}
	b, err := persistence.Load("global")
	if err != nil {
		panic(fmt.Errorf("load global from database: %w", err))
	}
	f(string(b))
}

func (s *JsonDb) storeGlobal() error {
	if persistence == nil {
		return storeGlobalToFile(s.Global, s.GlobalFilePath)
	}
	if s.Global != nil {
		in, out := rate.GlobalTraffic()
		s.Global.Lock()
		s.Global.InletFlow, s.Global.ExportFlow = in, out
		s.Global.Unlock()
	}
	b, err := json.Marshal(s.Global)
	if err != nil {
		return err
	}
	return persistence.Save("global", b)
}

// ReadImport validates existing JSON and legacy files without changing them.
// Missing files produce empty categories, just as a fresh file deployment does.
func ReadImport(root string) (map[string][]byte, error) {
	result := make(map[string][]byte)
	for _, item := range []struct {
		kind  string
		value interface{}
	}{
		{"clients", Client{}}, {"tasks", Tunnel{}}, {"hosts", Host{}},
	} {
		b, err := os.ReadFile(filepath.Join(root, "conf", item.kind+".json"))
		if err != nil && !os.IsNotExist(err) {
			return nil, err
		}
		values := []interface{}{}
		if err = loadJsonFile(b, item.value, func(v interface{}) { values = append(values, v) }); err != nil {
			return nil, fmt.Errorf("invalid %s JSON; convert legacy data before import: %w", item.kind, err)
		}
		result[item.kind], err = json.Marshal(values)
		if err != nil {
			return nil, err
		}
	}
	b, err := os.ReadFile(filepath.Join(root, "conf", "global.json"))
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	if len(bytes.TrimSpace(b)) == 0 || string(bytes.TrimSpace(b)) == "null" {
		b = []byte("{}")
	}
	if !json.Valid(b) {
		return nil, fmt.Errorf("invalid global JSON")
	}
	result["global"] = b
	return result, nil
}
