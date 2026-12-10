package cluster

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

func validAction(action, kind string) bool {
	switch action {
	case "disconnect_client", "update_client":
		return kind == "clients"
	case "restart_task", "stop_task":
		return kind == "tasks"
	case "reset_flow":
		return kind == "clients" || kind == "tasks" || kind == "hosts" || kind == "global"
	}
	return false
}
func (s *Store) Enqueue(node, action, kind string, id int, payload json.RawMessage) (int64, error) {
	if e := s.ready(); e != nil {
		return 0, e
	}
	if !validNode(node) || !validAction(action, kind) || !validObject(kind, id) {
		return 0, errors.New("cluster: invalid command")
	}
	if len(payload) == 0 {
		payload = []byte("{}")
	}
	if !json.Valid(payload) {
		return 0, errors.New("cluster: invalid command payload")
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	r, e := s.DB.ExecContext(ctx, `INSERT INTO nps_cluster_commands(node,action,kind,object_id,payload,state,updated)
 VALUES(?,?,?,?,?,'queued',UTC_TIMESTAMP(6))`, node, action, kind, id, []byte(payload))
	if e != nil {
		return 0, dbError(e)
	}
	id64, e := r.LastInsertId()
	return id64, dbError(e)
}

const commandFields = "id,node,action,kind,object_id,payload,state,error_text,updated"

type scanner interface{ Scan(...any) error }

func scanCommand(row scanner) (Command, error) {
	var c Command
	e := row.Scan(&c.ID, &c.Node, &c.Action, &c.Kind, &c.ObjectID, &c.Payload, &c.State, &c.Error, &c.Updated)
	if errors.Is(e, sql.ErrNoRows) {
		return Command{}, ErrNotFound
	}
	return c, dbError(e)
}
func (s *Store) ClaimCommands(limit int) ([]Command, error) {
	if limit <= 0 || limit > 1000 {
		return nil, errors.New("cluster: invalid command limit")
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	tx, e := s.begin(ctx)
	if e != nil {
		return nil, e
	}
	defer tx.Rollback()
	rows, e := tx.QueryContext(ctx, "SELECT "+commandFields+` FROM nps_cluster_commands
 WHERE node=? AND (state='queued' OR (state='running' AND updated<TIMESTAMPADD(SECOND,-60,UTC_TIMESTAMP(6))))
 ORDER BY id LIMIT ? FOR UPDATE`, s.Node, limit)
	if e != nil {
		return nil, dbError(e)
	}
	out := []Command{}
	for rows.Next() {
		c, e := scanCommand(rows)
		if e != nil {
			rows.Close()
			return nil, e
		}
		out = append(out, c)
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return nil, dbError(e)
	}
	for i := range out {
		if _, e = tx.ExecContext(ctx, "UPDATE nps_cluster_commands SET state='running',error_text='',updated=UTC_TIMESTAMP(6) WHERE id=?", out[i].ID); e != nil {
			return nil, dbError(e)
		}
		out[i], e = scanCommand(tx.QueryRowContext(ctx, "SELECT "+commandFields+" FROM nps_cluster_commands WHERE id=?", out[i].ID))
		if e != nil {
			return nil, e
		}
	}
	if e = tx.Commit(); e != nil {
		return nil, dbError(e)
	}
	return out, nil
}
func (s *Store) FinishCommand(id int64, errorText string) error {
	if e := s.ready(); e != nil {
		return e
	}
	if id <= 0 {
		return errors.New("cluster: invalid command ID")
	}
	state, message := "done", ""
	// Executor errors may contain credentials or connection strings. Persist only a safe status.
	if errorText != "" {
		state, message = "failed", "operation failed"
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	result, e := s.DB.ExecContext(ctx, "UPDATE nps_cluster_commands SET state=?,error_text=?,updated=UTC_TIMESTAMP(6) WHERE id=? AND node=? AND state='running'", state, message, id, s.Node)
	if e != nil {
		return dbError(e)
	}
	n, e := result.RowsAffected()
	if e != nil {
		return dbError(e)
	}
	if n != 1 {
		return ErrConflict
	}
	return nil
}
func (s *Store) GetCommand(id int64) (Command, error) {
	if e := s.ready(); e != nil {
		return Command{}, e
	}
	if id <= 0 {
		return Command{}, errors.New("cluster: invalid command ID")
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	return scanCommand(s.DB.QueryRowContext(ctx, "SELECT "+commandFields+" FROM nps_cluster_commands WHERE id=?", id))
}
