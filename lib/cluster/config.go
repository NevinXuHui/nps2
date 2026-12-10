package cluster

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

func scope(kind, node string) string {
	if kind == "global" {
		return node
	}
	return ""
}

func (s *Store) Snapshot() (Snapshot, error) {
	out := Snapshot{Records: []Record{}}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	tx, e := s.begin(ctx)
	if e != nil {
		return out, e
	}
	defer tx.Rollback()
	// The first non-locking read establishes the repeatable-read snapshot for both queries.
	if e = tx.QueryRowContext(ctx, "SELECT revision FROM nps_cluster_meta WHERE id=1").Scan(&out.Revision); e != nil {
		return out, dbError(e)
	}
	rows, e := tx.QueryContext(ctx, `SELECT kind,object_id,node,version,deleted,data FROM nps_cluster_objects
 WHERE deleted=FALSE AND (kind<>'global' OR node=?) ORDER BY kind,object_id,node`, s.Node)
	if e != nil {
		return Snapshot{}, dbError(e)
	}
	for rows.Next() {
		var r Record
		if e = rows.Scan(&r.Kind, &r.ID, &r.Node, &r.Version, &r.Deleted, &r.Data); e != nil {
			rows.Close()
			return Snapshot{}, dbError(e)
		}
		out.Records = append(out.Records, r)
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return Snapshot{}, dbError(e)
	}
	if e = tx.Commit(); e != nil {
		return Snapshot{}, dbError(e)
	}
	return out, nil
}
func (s *Store) Apply(c Change) (Record, error) {
	records, e := s.ApplyBatch([]Change{c})
	if e != nil {
		return Record{}, e
	}
	return records[0], nil
}
func (s *Store) ApplyBatch(changes []Change) ([]Record, error) {
	vals := make([]validated, len(changes))
	for i, c := range changes {
		v, e := validate(c)
		if e != nil {
			return nil, e
		}
		vals[i] = v
	}
	out := make([]Record, 0, len(changes))
	e := s.configTx(func(ctx context.Context, tx *sql.Tx, revision *int64) error {
		for _, v := range vals {
			r, e := applyOne(ctx, tx, v, revision)
			if e != nil {
				return e
			}
			out = append(out, r)
		}
		if e := checkReferences(ctx, tx, vals); e != nil {
			return e
		}
		if e := checkClientCredentials(ctx, tx); e != nil {
			return e
		}
		return checkHostRoutes(ctx, tx)
	})
	if e != nil {
		return nil, e
	}
	return out, nil
}
func applyOne(ctx context.Context, tx *sql.Tx, v validated, revision *int64) (Record, error) {
	c := v.change
	sc := scope(c.Kind, c.Node)
	var current int64
	var deleted bool
	e := tx.QueryRowContext(ctx, "SELECT version,deleted FROM nps_cluster_objects WHERE kind=? AND object_id=? AND scope=?", c.Kind, c.ID, sc).Scan(&current, &deleted)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return Record{}, dbError(e)
	}
	exists := e == nil
	if c.Expected == 0 {
		if exists {
			if deleted {
				return Record{}, ErrConflict
			}
			return Record{}, ErrDuplicate
		}
	} else if !exists || deleted || current != c.Expected {
		return Record{}, ErrConflict
	}
	if e = nextRevision(revision); e != nil {
		return Record{}, e
	}
	data := c.Data
	if c.Delete {
		data = []byte("null")
	}
	r := Record{Kind: c.Kind, ID: c.ID, Node: c.Node, Version: *revision, Deleted: c.Delete, Data: data}
	if exists {
		_, e = tx.ExecContext(ctx, "UPDATE nps_cluster_objects SET node=?,version=?,deleted=?,data=? WHERE kind=? AND object_id=? AND scope=?", c.Node, *revision, c.Delete, []byte(data), c.Kind, c.ID, sc)
	} else {
		_, e = tx.ExecContext(ctx, "INSERT INTO nps_cluster_objects(kind,object_id,scope,node,version,deleted,data) VALUES(?,?,?,?,?,?,?)", c.Kind, c.ID, sc, c.Node, *revision, false, []byte(data))
	}
	if e != nil {
		return Record{}, dbError(e)
	}
	if _, e = tx.ExecContext(ctx, "DELETE FROM nps_cluster_keys WHERE kind=? AND object_id=?", c.Kind, c.ID); e != nil {
		return Record{}, dbError(e)
	}
	if !c.Delete {
		for _, k := range v.keys {
			if _, e = tx.ExecContext(ctx, "INSERT INTO nps_cluster_keys(key_type,key_hash,kind,object_id) VALUES(?,?,?,?)", k.kind, k.hash[:], c.Kind, c.ID); e != nil {
				return Record{}, dbError(e)
			}
		}
	}
	if c.ID > 0 {
		if _, e = tx.ExecContext(ctx, `INSERT INTO nps_cluster_sequences(kind,value) VALUES(?,?)
   ON DUPLICATE KEY UPDATE value=GREATEST(value,?)`, c.Kind, c.ID, c.ID); e != nil {
			return Record{}, dbError(e)
		}
	}
	return r, nil
}
func checkReferences(ctx context.Context, tx *sql.Tx, vals []validated) error {
	deletedClients := make(map[int]bool)
	for _, v := range vals {
		if v.change.Kind == "clients" && v.change.Delete {
			deletedClients[v.change.ID] = true
		}
		if v.change.Delete || v.client <= 0 {
			continue
		}
		var id int
		e := tx.QueryRowContext(ctx, "SELECT object_id FROM nps_cluster_objects WHERE kind='clients' AND object_id=? AND scope='' AND deleted=FALSE", v.client).Scan(&id)
		if errors.Is(e, sql.ErrNoRows) {
			return errors.New("cluster: client reference not found")
		}
		if e != nil {
			return dbError(e)
		}
	}
	if len(deletedClients) == 0 {
		return nil
	}
	// Read the final transaction state, so a batch may remove or reassign all dependencies.
	rows, e := tx.QueryContext(ctx, "SELECT kind,object_id,node,data FROM nps_cluster_objects WHERE kind IN ('tasks','hosts') AND deleted=FALSE")
	if e != nil {
		return dbError(e)
	}
	defer rows.Close()
	for rows.Next() {
		var c Change
		if e = rows.Scan(&c.Kind, &c.ID, &c.Node, &c.Data); e != nil {
			return dbError(e)
		}
		v, e := validate(c)
		if e != nil {
			return e
		}
		if deletedClients[v.client] {
			return errors.New("cluster: client is still referenced")
		}
	}
	if e = rows.Err(); e != nil {
		return dbError(e)
	}
	return nil
}
func (s *Store) AllocateID(kind string) (int, error) {
	if kind != "clients" && kind != "tasks" && kind != "hosts" {
		return 0, errors.New("cluster: invalid sequence kind")
	}
	var id int
	e := s.configTx(func(ctx context.Context, tx *sql.Tx, _ *int64) error {
		if _, e := tx.ExecContext(ctx, "INSERT IGNORE INTO nps_cluster_sequences(kind,value) VALUES(?,0)", kind); e != nil {
			return dbError(e)
		}
		var value int64
		if e := tx.QueryRowContext(ctx, "SELECT value FROM nps_cluster_sequences WHERE kind=? FOR UPDATE", kind).Scan(&value); e != nil {
			return dbError(e)
		}
		if value >= maxID || value < 0 {
			return errors.New("cluster: ID sequence exhausted")
		}
		id = int(value + 1)
		_, e := tx.ExecContext(ctx, "UPDATE nps_cluster_sequences SET value=? WHERE kind=?", id, kind)
		return dbError(e)
	})
	return id, e
}
func (s *Store) Import(records []Record) error {
	vals := make([]validated, len(records))
	for i, r := range records {
		if r.Deleted {
			return errors.New("cluster: cannot import tombstone")
		}
		v, e := validate(Change{Kind: r.Kind, ID: r.ID, Node: r.Node, Data: r.Data})
		if e != nil {
			return e
		}
		vals[i] = v
	}
	return s.configTx(func(ctx context.Context, tx *sql.Tx, revision *int64) error {
		var n int64
		if e := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM nps_cluster_objects").Scan(&n); e != nil {
			return dbError(e)
		}
		if n != 0 {
			return ErrConflict
		}
		for _, v := range vals {
			if _, e := applyOne(ctx, tx, v, revision); e != nil {
				return e
			}
		}
		if e := checkReferences(ctx, tx, vals); e != nil {
			return fmt.Errorf("cluster: import rejected: %w", e)
		}
		if e := checkClientCredentials(ctx, tx); e != nil {
			return e
		}
		return checkHostRoutes(ctx, tx)
	})
}
