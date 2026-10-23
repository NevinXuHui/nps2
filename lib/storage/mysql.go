// Package storage provides the optional MySQL persistence backend. Runtime
// forwarding state remains in memory; only persistent configuration is stored.
package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/go-sql-driver/mysql"
)

type MySQL struct{ DB *sql.DB }

// Open validates the DSN and connectivity without including credentials in errors.
func Open(dsn string) (*MySQL, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || cfg.DBName == "" {
		return nil, errors.New("invalid mysql DSN or missing database name")
	}
	cfg.ParseTime = true
	if cfg.Timeout == 0 {
		cfg.Timeout = 5 * time.Second
	}
	if cfg.ReadTimeout == 0 {
		cfg.ReadTimeout = 10 * time.Second
	}
	if cfg.WriteTimeout == 0 {
		cfg.WriteTimeout = 10 * time.Second
	}
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		return nil, errors.New("cannot open mysql driver")
	}
	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(3)
	db.SetConnMaxLifetime(3 * time.Minute)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err = db.PingContext(ctx); err != nil {
		db.Close()
		return nil, errors.New("cannot connect to mysql; check address, credentials and database permissions")
	}
	s := &MySQL{DB: db}
	if err = s.schema(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("initialize mysql schema: %w", err)
	}
	return s, nil
}

func (s *MySQL) schema(ctx context.Context) error {
	for _, query := range []string{
		`CREATE TABLE IF NOT EXISTS nps_objects (kind VARCHAR(16) NOT NULL, object_id BIGINT NOT NULL, payload JSON NOT NULL, PRIMARY KEY(kind, object_id)) ENGINE=InnoDB`,
		`CREATE TABLE IF NOT EXISTS nps_migrations (name VARCHAR(64) PRIMARY KEY, applied_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP) ENGINE=InnoDB`,
		`CREATE TABLE IF NOT EXISTS nps_access_logs (
		 id VARCHAR(36) PRIMARY KEY, kind VARCHAR(16) NOT NULL, client_id BIGINT NOT NULL,
		 tunnel_id BIGINT NOT NULL, host_id BIGINT NOT NULL, source_ip VARCHAR(64) NOT NULL,
		 started_at DATETIME(6) NOT NULL, status_code INT NOT NULL, state VARCHAR(16) NOT NULL,
		 payload JSON NOT NULL,
		 INDEX idx_access_time(started_at, id), INDEX idx_access_client(client_id, started_at),
		 INDEX idx_access_tunnel(tunnel_id, started_at), INDEX idx_access_host(host_id, started_at),
		 INDEX idx_access_source(source_ip, started_at), INDEX idx_access_http(status_code, started_at)
		) ENGINE=InnoDB`,
	} {
		if _, err := s.DB.ExecContext(ctx, query); err != nil {
			return err
		}
	}
	return nil
}

func validKind(kind string) bool {
	return kind == "clients" || kind == "tasks" || kind == "hosts" || kind == "global"
}

func (s *MySQL) Load(kind string) ([]byte, error) {
	if !validKind(kind) {
		return nil, errors.New("invalid object kind")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	rows, err := s.DB.QueryContext(ctx, `SELECT payload FROM nps_objects WHERE kind=? ORDER BY object_id`, kind)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []json.RawMessage{}
	for rows.Next() {
		var b json.RawMessage
		if err = rows.Scan(&b); err != nil {
			return nil, err
		}
		items = append(items, b)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	if kind == "global" {
		if len(items) == 0 {
			return []byte("{}"), nil
		}
		return items[0], nil
	}
	return json.Marshal(items)
}

func replace(ctx context.Context, tx *sql.Tx, kind string, data []byte) error {
	if !validKind(kind) {
		return errors.New("invalid object kind")
	}
	var items []json.RawMessage
	if kind == "global" {
		if !json.Valid(data) {
			return errors.New("invalid global JSON")
		}
		items = []json.RawMessage{data}
	} else if err := json.Unmarshal(data, &items); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM nps_objects WHERE kind=?`, kind); err != nil {
		return err
	}
	for _, b := range items {
		var obj struct{ Id int64 }
		if string(b) == "null" {
			continue
		}
		if err := json.Unmarshal(b, &obj); err != nil {
			return err
		}
		if kind != "global" && obj.Id == 0 {
			return errors.New("persistent object has no id")
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO nps_objects(kind,object_id,payload) VALUES(?,?,?)`, kind, obj.Id, string(b)); err != nil {
			return err
		}
	}
	return nil
}

func (s *MySQL) Save(kind string, data []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = replace(ctx, tx, kind, data); err != nil {
		return err
	}
	return tx.Commit()
}

// Import replaces all four categories in one transaction, only in a completely
// empty database. It never treats an empty category in an existing DB as missing.
func (s *MySQL) Import(data map[string][]byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// A singleton marker serializes concurrent import attempts as well.
	if _, err = tx.ExecContext(ctx, `INSERT INTO nps_migrations(name) VALUES('json-import-v1')`); err != nil {
		return errors.New("database already imported or migration marker unavailable")
	}
	var count int
	if err = tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM nps_objects`).Scan(&count); err != nil {
		return err
	}
	if count != 0 {
		return errors.New("refusing import into nonempty database")
	}
	for _, kind := range []string{"clients", "tasks", "hosts", "global"} {
		b, ok := data[kind]
		if !ok {
			return fmt.Errorf("missing %s import data", kind)
		}
		if err = replace(ctx, tx, kind, b); err != nil {
			return fmt.Errorf("import %s: %w", kind, err)
		}
	}
	return tx.Commit()
}
