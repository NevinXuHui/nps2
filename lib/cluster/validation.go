package cluster

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"strings"
)

func validNode(node string) bool {
	if len(node) == 0 || len(node) > 64 {
		return false
	}
	for _, c := range []byte(node) {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == '.') {
			return false
		}
	}
	return true
}
func validObject(kind string, id int) bool {
	switch kind {
	case "clients", "tasks", "hosts":
		return id > 0 && id <= maxID
	case "global":
		return id == 0
	}
	return false
}

type reservation struct {
	kind string
	hash [32]byte
}
type validated struct {
	change Change
	keys   []reservation
	client int
}

func objectFields(data json.RawMessage) (map[string]json.RawMessage, error) {
	invalid := errors.New("cluster: invalid object change")
	decoder := json.NewDecoder(bytes.NewReader(data))
	token, err := decoder.Token()
	if err != nil || token != json.Delim('{') {
		return nil, invalid
	}
	fields := make(map[string]json.RawMessage)
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return nil, invalid
		}
		key, ok := token.(string)
		if !ok {
			return nil, invalid
		}
		// Match encoding/json's Unicode folding for every field used by storage.
		canonical := strings.ToLower(key)
		for _, protected := range []string{"id", "client", "verifykey", "registerkey", "webusername", "password"} {
			if strings.EqualFold(key, protected) {
				canonical = protected
				break
			}
		}
		if _, exists := fields[canonical]; exists {
			return nil, invalid
		}
		var value json.RawMessage
		if decoder.Decode(&value) != nil {
			return nil, invalid
		}
		fields[canonical] = value
	}
	if _, err := decoder.Token(); err != nil {
		return nil, invalid
	}
	return fields, nil
}

func validate(c Change) (validated, error) {
	v := validated{change: c}
	invalid := errors.New("cluster: invalid object change")
	if !validObject(c.Kind, c.ID) || !validNode(c.Node) || c.Expected < 0 {
		return v, invalid
	}
	if c.Delete {
		if c.Expected == 0 || len(bytes.TrimSpace(c.Data)) != 0 {
			return v, invalid
		}
		return v, nil
	}
	if !json.Valid(c.Data) {
		return v, invalid
	}
	canonical, err := objectFields(c.Data)
	if err != nil {
		return v, invalid
	}
	if value, ok := canonical["id"]; ok {
		var id int
		if bytes.Equal(bytes.TrimSpace(value), []byte("null")) || json.Unmarshal(value, &id) != nil || id != c.ID {
			return v, invalid
		}
	}
	if c.Kind == "tasks" || c.Kind == "hosts" {
		if value, ok := canonical["client"]; ok {
			ref, err := objectFields(value)
			if err != nil {
				return v, invalid
			}
			value, found := ref["id"]
			// -1 refers to the owning node's virtual local client, never a shared client row.
			if !found || json.Unmarshal(value, &v.client) != nil || (v.client != -1 && (v.client <= 0 || v.client > maxID)) {
				return v, invalid
			}
		}
	}
	unique := []string{}
	if c.Kind == "clients" {
		unique = []string{"verifykey", "registerkey", "webusername"}
	} else if c.Kind == "tasks" {
		unique = []string{"password"}
	}
	seen := make(map[reservation]bool)
	for _, key := range unique {
		if value, ok := canonical[key]; ok {
			var text string
			if bytes.Equal(bytes.TrimSpace(value), []byte("null")) || json.Unmarshal(value, &text) != nil {
				return v, invalid
			}
			if text != "" {
				keyType := c.Kind + "." + key
				// Both client credentials authenticate in the same matching space.
				if key == "registerkey" {
					keyType = "clients.verifykey"
				}
				k := reservation{keyType, sha256.Sum256([]byte(text))}
				// A client may use one credential for both registration and verification.
				if !seen[k] {
					v.keys = append(v.keys, k)
					seen[k] = true
				}
			}
		}
	}
	return v, nil
}
