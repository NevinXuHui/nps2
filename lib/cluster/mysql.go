package cluster

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/go-sql-driver/mysql"
)

const operationTimeout = 15 * time.Second
// Startup includes authentication and all schema checks over the same tunnel.
// Keep normal operations bounded separately from this sequence of round trips.
const initializationTimeout = time.Minute
const maxID = 1<<31 - 1

// Open adds only cluster-owned tables and never returns driver errors containing a DSN.
func Open(dsn, node string) (*Store, error) {
	if !validNode(node) {
		return nil, errors.New("cluster: invalid node")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || cfg.DBName == "" {
		return nil, errors.New("cluster: invalid database configuration")
	}
	cfg.ParseTime = true
	cfg.Loc = time.UTC
	cfg.Timeout = 5 * time.Second
	cfg.ReadTimeout = 10 * time.Second
	cfg.WriteTimeout = 10 * time.Second
	cfg.MultiStatements = false
	// Application DSN session parameters must not weaken timestamp consistency.
	if cfg.Params == nil {
		cfg.Params = make(map[string]string)
	}
	cfg.Params["time_zone"] = "'" + "+00:00" + "'"
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		return nil, ErrUnavailable
	}
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(4)
	db.SetConnMaxLifetime(5 * time.Minute)
	db.SetConnMaxIdleTime(time.Minute)
	ctx, cancel := context.WithTimeout(context.Background(), initializationTimeout)
	defer cancel()
	if err = db.PingContext(ctx); err != nil {
		db.Close()
		return nil, ErrUnavailable
	}
	for _, q := range schema {
		if _, err = db.ExecContext(ctx, q); err != nil {
			db.Close()
			return nil, dbError(err)
		}
	}
	return &Store{DB: db, Node: node}, nil
}

var schema = []string{
	`CREATE TABLE IF NOT EXISTS nps_cluster_meta (id TINYINT PRIMARY KEY, revision BIGINT NOT NULL) ENGINE=InnoDB`,
	`INSERT IGNORE INTO nps_cluster_meta(id,revision) VALUES(1,0)`,
	`CREATE TABLE IF NOT EXISTS nps_cluster_objects (
 kind VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 object_id INT NOT NULL, scope VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 node VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 version BIGINT NOT NULL, deleted BOOLEAN NOT NULL, data LONGBLOB NOT NULL,
 PRIMARY KEY(kind,object_id,scope)) ENGINE=InnoDB`,
	`CREATE TABLE IF NOT EXISTS nps_cluster_keys (
 key_type VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 key_hash BINARY(32) NOT NULL, kind VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 object_id INT NOT NULL, PRIMARY KEY(key_type,key_hash), KEY object_key(kind,object_id)) ENGINE=InnoDB`,
	`CREATE TABLE IF NOT EXISTS nps_cluster_sequences (
 kind VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY, value BIGINT NOT NULL) ENGINE=InnoDB`,
	`CREATE TABLE IF NOT EXISTS nps_cluster_nodes (
 node VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
 name VARCHAR(255) NOT NULL, seen DATETIME(6) NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
	`CREATE TABLE IF NOT EXISTS nps_cluster_runtime (
 kind VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, object_id INT NOT NULL,
 node VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 data LONGBLOB NOT NULL, updated DATETIME(6) NOT NULL,
 PRIMARY KEY(kind,object_id,node)) ENGINE=InnoDB`,
	`CREATE TABLE IF NOT EXISTS nps_cluster_commands (
 id BIGINT AUTO_INCREMENT PRIMARY KEY,
 node VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 action VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 kind VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 object_id INT NOT NULL, payload LONGBLOB NOT NULL,
 state VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 error_text VARCHAR(255) NOT NULL DEFAULT '',
 updated DATETIME(6) NOT NULL, KEY pending(node,state,updated,id)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4`,
}

func dbError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrConflict) || errors.Is(err, ErrDuplicate) || errors.Is(err, ErrNotFound) {
		return err
	}
	var me *mysql.MySQLError
	if errors.As(err, &me) && me.Number == 1062 {
		return ErrDuplicate
	}
	return ErrUnavailable
}
func (s *Store) ready() error {
	if s == nil || s.DB == nil {
		return ErrUnavailable
	}
	if !validNode(s.Node) {
		return errors.New("cluster: invalid node")
	}
	return nil
}
func (s *Store) begin(ctx context.Context) (*sql.Tx, error) {
	if e := s.ready(); e != nil {
		return nil, e
	}
	tx, e := s.DB.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	return tx, dbError(e)
}

// configTx serializes configuration commits and ID allocation through a single revision row.
// Runtime and command operations do not acquire this lock.
func (s *Store) configTx(fn func(context.Context, *sql.Tx, *int64) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	tx, e := s.begin(ctx)
	if e != nil {
		return e
	}
	defer tx.Rollback()
	var revision int64
	if e = tx.QueryRowContext(ctx, "SELECT revision FROM nps_cluster_meta WHERE id=1 FOR UPDATE").Scan(&revision); e != nil {
		return dbError(e)
	}
	old := revision
	if e = fn(ctx, tx, &revision); e != nil {
		return e
	}
	if revision != old {
		if _, e = tx.ExecContext(ctx, "UPDATE nps_cluster_meta SET revision=? WHERE id=1", revision); e != nil {
			return dbError(e)
		}
	}
	return dbError(tx.Commit())
}
func nextRevision(revision *int64) error {
	if *revision == int64(1<<63-1) {
		return fmt.Errorf("cluster: revision exhausted")
	}
	*revision++
	return nil
}
