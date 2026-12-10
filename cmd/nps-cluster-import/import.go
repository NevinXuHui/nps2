package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"regexp"
	"sort"
	"strings"

	"github.com/djylb/nps/lib/cluster"
	"github.com/djylb/nps/lib/file"
)

var nodePattern = regexp.MustCompile(`^[a-zA-Z0-9_.-]{1,64}$`)
var kinds = []string{"clients", "tasks", "hosts", "global"}

func sourceFieldNames(kind string) map[string]string {
	var value any
	switch kind {
	case "clients":
		value = file.Client{}
	case "tasks":
		value = file.Tunnel{}
	case "hosts":
		value = file.Host{}
	case "global":
		value = file.Glob{}
	}
	names := map[string]string{}
	var collect func(reflect.Type)
	collect = func(t reflect.Type) {
		for i := 0; i < t.NumField(); i++ {
			f := t.Field(i)
			if f.PkgPath != "" {
				continue
			}
			if f.Anonymous && f.Type.Kind() == reflect.Struct {
				collect(f.Type)
				continue
			}
			names[strings.ToLower(f.Name)] = f.Name
		}
	}
	collect(reflect.TypeOf(value))
	return names
}

type sourceData struct {
	Node string
	Data map[string][]byte
}

type importBatch struct {
	Records        []cluster.Record
	Runtime        map[string][]cluster.Runtime
	Counts         map[string]int
	NodeCounts     map[string]map[string]int
	SkippedVirtual int
}

func decodeObjects(kind string, data []byte) ([]json.RawMessage, error) {
	if kind == "global" {
		trimmed := bytes.TrimSpace(data)
		if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
			return []json.RawMessage{json.RawMessage(`{}`)}, nil
		}
		return []json.RawMessage{data}, nil
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return nil, errors.New("empty source category")
	}
	if trimmed[0] == '[' {
		var items []json.RawMessage
		if json.Unmarshal(trimmed, &items) != nil {
			return nil, errors.New("invalid source category JSON")
		}
		return items, nil
	}
	// Older file storage writes one JSON object per line, without an array.
	decoder := json.NewDecoder(bytes.NewReader(data))
	items := []json.RawMessage{}
	for {
		var item json.RawMessage
		if err := decoder.Decode(&item); err == io.EOF {
			break
		} else if err != nil {
			return nil, errors.New("invalid source category JSON")
		}
		items = append(items, item)
	}
	return items, nil
}

func buildImport(sources []sourceData) (importBatch, error) {
	batch := importBatch{Runtime: map[string][]cluster.Runtime{}, Counts: map[string]int{}, NodeCounts: map[string]map[string]int{}}
	seenNodes := map[string]bool{}
	ids := map[string]map[int]bool{}
	keys := map[string]map[string]bool{}
	credentials := map[string]int{}
	type reference struct {
		kind       string
		id, client int
	}
	refs := []reference{}
	for _, source := range sources {
		if !nodePattern.MatchString(source.Node) || seenNodes[source.Node] {
			return batch, errors.New("invalid or duplicate source node")
		}
		seenNodes[source.Node] = true
		batch.NodeCounts[source.Node] = map[string]int{}
		for _, kind := range kinds {
			canonicalNames := sourceFieldNames(kind)
			data, ok := source.Data[kind]
			if !ok {
				return batch, fmt.Errorf("source node %s missing %s", source.Node, kind)
			}
			items, err := decodeObjects(kind, data)
			if err != nil {
				return batch, fmt.Errorf("source node %s invalid %s", source.Node, kind)
			}
			for _, raw := range items {
				var fields map[string]json.RawMessage
				if json.Unmarshal(raw, &fields) != nil || fields == nil {
					return batch, fmt.Errorf("source node %s has invalid %s object", source.Node, kind)
				}
				// Reject ambiguous casing rather than allowing runtime fields to evade sanitation.
				lowerKeys := map[string]bool{}
				for name := range fields {
					lower := strings.ToLower(name)
					if canonical, known := canonicalNames[lower]; known && canonical != name {
						return batch, errors.New("source object field casing is not canonical")
					}
					if lowerKeys[lower] {
						return batch, errors.New("ambiguous source object fields")
					}
					lowerKeys[lower] = true
				}
				var meta struct {
					Id                                            int
					VerifyKey, RegisterKey, WebUserName, Password string
					Client                                        *struct{ Id int }
				}
				if json.Unmarshal(raw, &meta) != nil {
					return batch, errors.New("invalid source object fields")
				}
				if kind == "global" {
					meta.Id = 0
				} else if kind == "clients" && meta.Id == -1 {
					batch.SkippedVirtual++
					row, err := runtimeBaseline(kind, meta.Id, fields)
					if err != nil {
						return batch, err
					}
					batch.Runtime[source.Node] = append(batch.Runtime[source.Node], row)
					continue
				} else if meta.Id <= 0 || int64(meta.Id) > 2147483647 {
					return batch, fmt.Errorf("invalid %s identifier", kind)
				}
				if ids[kind] == nil {
					ids[kind] = map[int]bool{}
				}
				if kind != "global" && ids[kind][meta.Id] {
					return batch, fmt.Errorf("duplicate %s identifier %d", kind, meta.Id)
				}
				ids[kind][meta.Id] = true
				if kind == "clients" && meta.VerifyKey == "" {
					return batch, errors.New("client verification key is empty")
				}
				reservations := map[string]string{}
				if kind == "clients" {
					for _, credential := range []string{meta.VerifyKey, meta.RegisterKey} {
						if credential == "" {
							continue
						}
						if owner, exists := credentials[credential]; exists && owner != meta.Id {
							return batch, errors.New("duplicate client credential")
						}
						credentials[credential] = meta.Id
					}
					reservations["client login name"] = meta.WebUserName
				}
				if kind == "tasks" {
					reservations["task password"] = meta.Password
				}
				for key, value := range reservations {
					if value == "" {
						continue
					}
					if keys[key] == nil {
						keys[key] = map[string]bool{}
					}
					if keys[key][value] {
						return batch, fmt.Errorf("duplicate %s", key)
					}
					keys[key][value] = true
				}
				if kind == "tasks" || kind == "hosts" {
					if meta.Client == nil || meta.Client.Id == 0 || meta.Client.Id < -1 {
						return batch, fmt.Errorf("invalid %s client reference", kind)
					}
					refs = append(refs, reference{kind, meta.Id, meta.Client.Id})
				}
				config, err := file.ClusterConfig(kind, fields)
				if err != nil {
					return batch, fmt.Errorf("cannot sanitize %s identifier %d", kind, meta.Id)
				}
				batch.Records = append(batch.Records, cluster.Record{Kind: kind, ID: meta.Id, Node: source.Node, Data: config})
				batch.Counts[kind]++
				batch.NodeCounts[source.Node][kind]++
				row, err := runtimeBaseline(kind, meta.Id, fields)
				if err != nil {
					return batch, err
				}
				batch.Runtime[source.Node] = append(batch.Runtime[source.Node], row)
			}
		}
	}
	for _, ref := range refs {
		if ref.client != -1 && !ids["clients"][ref.client] {
			return batch, fmt.Errorf("%s identifier %d references missing client %d", ref.kind, ref.id, ref.client)
		}
	}
	if len(sources) == 0 {
		return batch, errors.New("no source nodes")
	}
	return batch, nil
}

func runtimeBaseline(kind string, id int, fields map[string]json.RawMessage) (cluster.Runtime, error) {
	result := map[string]json.RawMessage{}
	selected := []string{"Flow"}
	if kind == "clients" {
		selected = append(selected, "ConnectionHistory", "LastOnlineTime", "InletFlow", "ExportFlow")
		result["IsConnect"] = json.RawMessage("false")
	}
	if kind == "global" {
		selected = []string{"InletFlow", "ExportFlow"}
	}
	for _, key := range selected {
		if value, ok := fields[key]; ok {
			result[key] = value
		}
	}
	data, err := json.Marshal(result)
	if err != nil {
		return cluster.Runtime{}, errors.New("cannot encode runtime baseline")
	}
	return cluster.Runtime{Kind: kind, ID: id, Data: data}, nil
}

func configurationDigest(records []cluster.Record) (string, error) {
	canonical := make([]cluster.Record, 0, len(records))
	for _, r := range records {
		if r.Deleted {
			return "", errors.New("unexpected deleted configuration")
		}
		var object any
		decoder := json.NewDecoder(bytes.NewReader(r.Data))
		decoder.UseNumber()
		if decoder.Decode(&object) != nil {
			return "", errors.New("invalid configuration JSON")
		}
		data, err := json.Marshal(object)
		if err != nil {
			return "", errors.New("invalid configuration JSON")
		}
		canonical = append(canonical, cluster.Record{Kind: r.Kind, ID: r.ID, Node: r.Node, Data: data})
	}
	sort.Slice(canonical, func(i, j int) bool {
		a, b := canonical[i], canonical[j]
		if a.Kind != b.Kind {
			return a.Kind < b.Kind
		}
		if a.ID != b.ID {
			return a.ID < b.ID
		}
		return a.Node < b.Node
	})
	data, err := json.Marshal(canonical)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func sameConfiguration(a, b []cluster.Record) bool {
	x, e1 := configurationDigest(a)
	y, e2 := configurationDigest(b)
	return e1 == nil && e2 == nil && x == y
}

// Reuse canonical JSON and deterministic kind/ID/node ordering for the baseline.
// Only source node, kind, ID and baseline data participate, never write timestamps.
func runtimeDigest(baselines map[string][]cluster.Runtime) (string, error) {
	rows := []cluster.Record{}
	for node, samples := range baselines {
		for _, sample := range samples {
			rows = append(rows, cluster.Record{Kind: sample.Kind, ID: sample.ID, Node: node, Data: sample.Data})
		}
	}
	return configurationDigest(rows)
}
