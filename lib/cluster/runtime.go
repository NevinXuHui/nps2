package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"
)

func (s *Store) Heartbeat(name string) error {
	if e := s.ready(); e != nil {
		return e
	}
	if !utf8.ValidString(name) || utf8.RuneCountInString(name) > 255 {
		return errors.New("cluster: invalid node name")
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	_, e := s.DB.ExecContext(ctx, `INSERT INTO nps_cluster_nodes(node,name,seen) VALUES(?,?,UTC_TIMESTAMP(6))
 ON DUPLICATE KEY UPDATE name=VALUES(name),seen=VALUES(seen)`, s.Node, name)
	return dbError(e)
}
func (s *Store) Nodes() ([]Node, error) {
	if e := s.ready(); e != nil {
		return nil, e
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	rows, e := s.DB.QueryContext(ctx, "SELECT node,name,seen FROM nps_cluster_nodes ORDER BY node")
	if e != nil {
		return nil, dbError(e)
	}
	defer rows.Close()
	out := []Node{}
	for rows.Next() {
		var n Node
		if e = rows.Scan(&n.ID, &n.Name, &n.Seen); e != nil {
			return nil, dbError(e)
		}
		out = append(out, n)
	}
	return out, dbError(rows.Err())
}
func (s *Store) PutRuntime(kind string, id int, data json.RawMessage) error {
	return s.PutRuntimes([]Runtime{{Kind: kind, ID: id, Data: data}})
}
func (s *Store) Runtime() ([]Runtime, error) {
	if e := s.ready(); e != nil {
		return nil, e
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	rows, e := s.DB.QueryContext(ctx, "SELECT kind,object_id,node,data,updated FROM nps_cluster_runtime ORDER BY kind,object_id,node")
	if e != nil {
		return nil, dbError(e)
	}
	defer rows.Close()
	out := []Runtime{}
	for rows.Next() {
		var r Runtime
		if e = rows.Scan(&r.Kind, &r.ID, &r.Node, &r.Data, &r.Updated); e != nil {
			return nil, dbError(e)
		}
		out = append(out, r)
	}
	return out, dbError(rows.Err())
}

// PutRuntimes stores one node's samples atomically without advancing configuration revision.
// Node and Updated supplied by the caller are ignored.
func (s *Store) PutRuntimes(rows []Runtime) error {
	if e := s.ready(); e != nil {
		return e
	}
	for _, r := range rows {
		// Virtual clients are runtime-only and scoped to their node.
		if !(validObject(r.Kind, r.ID) || r.Kind == "clients" && r.ID == -1) || !json.Valid(r.Data) {
			return errors.New("cluster: invalid runtime")
		}
	}
	if len(rows) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	tx, e := s.begin(ctx)
	if e != nil {
		return e
	}
	defer tx.Rollback()
	const batchSize = 500
	for start := 0; start < len(rows); start += batchSize {
		end := start + batchSize
		if end > len(rows) {
			end = len(rows)
		}
		args := make([]any, 0, (end-start)*4)
		for _, r := range rows[start:end] {
			args = append(args, r.Kind, r.ID, s.Node, []byte(r.Data))
		}
		values := strings.TrimSuffix(strings.Repeat("(?,?,?,?,UTC_TIMESTAMP(6)),", end-start), ",")
		if _, e = tx.ExecContext(ctx, "INSERT INTO nps_cluster_runtime(kind,object_id,node,data,updated) VALUES "+values+" ON DUPLICATE KEY UPDATE data=VALUES(data),updated=VALUES(updated)", args...); e != nil {
			return dbError(e)
		}
	}
	return dbError(tx.Commit())
}
