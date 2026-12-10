package cluster

import (
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

var (
	ErrConflict    = errors.New("cluster: conflict")
	ErrNotFound    = errors.New("cluster: not found")
	ErrDuplicate   = errors.New("cluster: duplicate")
	ErrUnavailable = errors.New("cluster: unavailable")
)

type Record struct {
	Kind    string          `json:"kind"`
	ID      int             `json:"id"`
	Node    string          `json:"node"`
	Version int64           `json:"version"`
	Deleted bool            `json:"deleted"`
	Data    json.RawMessage `json:"data"`
}
type Snapshot struct {
	Revision int64
	Records  []Record
}
type Change struct {
	Kind     string
	ID       int
	Node     string
	Expected int64
	Data     json.RawMessage
	Delete   bool
}
type Store struct {
	DB   *sql.DB
	Node string
}
type Node struct {
	ID   string
	Name string
	Seen time.Time
}
type Runtime struct {
	Kind    string
	ID      int
	Node    string
	Data    json.RawMessage
	Updated time.Time
}
type Command struct {
	ID       int64
	Node     string
	Action   string
	Kind     string
	ObjectID int
	Payload  json.RawMessage
	State    string
	Error    string
	Updated  time.Time
}
