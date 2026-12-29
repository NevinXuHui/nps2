package server

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/djylb/nps/lib/cluster"
	"github.com/djylb/nps/lib/file"

	"github.com/djylb/nps/lib/proxy"
	"github.com/djylb/nps/lib/rate"
)

// s.closeClusterTask changes runtime only; desired state is committed separately.
func (s *Server) closeClusterTask(id int) {
	s.db.JsonDb.TaskLifecycleMu.Lock()
	defer s.db.JsonDb.TaskLifecycleMu.Unlock()
	s.closeTaskLocked(id)
}

func (s *Server) closeTaskLocked(id int) {
	if v, ok := s.tasks.LoadAndDelete(id); ok {
		if service, ok := v.(proxy.Service); ok {
			_ = service.Close()
		}
	}
}

func (s *Server) clusterTaskHooks() file.ClusterHooks {
	return file.ClusterHooks{
		Apply: func(apply func()) {
			s.db.JsonDb.TaskLifecycleMu.Lock()
			defer s.db.JsonDb.TaskLifecycleMu.Unlock()
			apply()
		},
		Before: func(kind string, id int) {
			switch kind {
			case "tasks":
				s.closeTaskLocked(id)
			case "hosts":
				s.hostCache.Remove(id)
			case "clients":
				if s.bridge != nil {
					s.bridge.DelClient(id)
				}
			}
		},
		After: func(kind string, id int, deleted bool) {
			if deleted {
				return
			}
			switch kind {
			case "tasks":
				if t, e := s.db.GetTask(id); e == nil && s.db.JsonDb.ClusterOwns(t.Node) {
					s.applyTaskLocked(t)
				}
			case "hosts":
				if h, e := s.db.GetHostById(id); e == nil && s.db.JsonDb.ClusterOwns(h.Node) {
					h.Lock()
					h.AppliedRevision = h.Revision
					h.ApplyError = ""
					h.Unlock()
				}
			}
		},
	}
}

func (s *Server) clusterWorker(ctx context.Context) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := s.db.JsonDb.ClusterSync(); err != nil {
				log.Warn("cluster configuration sync unavailable")
				continue
			}
			if err := s.processClusterCommands(); err != nil {
				log.Warn("cluster command sync unavailable")
			}
			s.dealClientData()
			_ = s.publishClusterRuntime()
			if err := s.db.JsonDb.ClusterRefreshRuntime(); err != nil {
				log.Warn("cluster runtime sync unavailable")
			}
		}
	}
}
func (s *Server) applyClusterTask(t *file.Tunnel) {
	s.db.JsonDb.TaskLifecycleMu.Lock()
	defer s.db.JsonDb.TaskLifecycleMu.Unlock()
	s.applyTaskLocked(t)
}

func (s *Server) applyTaskLocked(t *file.Tunnel) {
	if !s.db.JsonDb.ClusterOwns(t.Node) {
		return
	}
	if current, ok := s.db.JsonDb.Tasks.Load(t.Id); t.Id > 0 && (!ok || current != t) {
		return
	}
	t.RLock()
	enabled := t.Status
	t.RUnlock()
	if !enabled {
		s.closeTaskLocked(t.Id)
		setTaskRuntime(t, false, false, nil)
		return
	}
	err := s.addTaskLocked(t)
	_, running := s.tasks.Load(t.Id)
	setTaskRuntime(t, running, taskNeedsClient(t) && !s.taskClientOnline(t), err)
}

func setTaskRuntime(t *file.Tunnel, running, waiting bool, err error) {
	t.Lock()
	defer t.Unlock()
	t.RunStatus, t.WaitingClient = running, waiting && t.Status
	t.ApplyError = ""
	if err != nil {
		t.ApplyError = err.Error()
		t.WaitingClient = false
		return
	}
	t.AppliedRevision = t.Revision
}

func (s *Server) publishClusterRuntime() error {
	return s.db.JsonDb.ClusterWithLock(s.publishClusterRuntimeLocked)
}

func (s *Server) publishClusterRuntimeLocked() error {
	store := s.db.JsonDb.ClusterBackendStore()
	if store == nil {
		return nil
	}
	db := s.db.JsonDb
	db.Tasks.Range(func(_, v any) bool {
		t := v.(*file.Tunnel)
		if s.db.JsonDb.ClusterOwns(t.Node) {
			t.Lock()
			_, t.RunStatus = s.tasks.Load(t.Id)
			t.Unlock()
		}
		return true
	})
	if err := store.Heartbeat(s.db.JsonDb.ClusterNode()); err != nil {
		log.Warn("cluster heartbeat unavailable")
		return err
	}
	if err := store.PutRuntimes(file.ClusterRuntimeRows(db)); err != nil {
		log.Warn("cluster runtime persistence unavailable")
		return err
	}
	return nil
}

func (s *Server) processClusterCommands() error {
	store := s.db.JsonDb.ClusterBackendStore()
	commands, err := store.ClaimCommands(20)
	if err != nil {
		return err
	}
	for _, cmd := range commands {
		if err := s.db.JsonDb.ClusterWithLock(func() error {
			message, err := s.executeClusterCommandOnce(cmd)
			if err != nil {
				return err
			}
			return store.FinishCommand(cmd.ID, message)
		}); err != nil {
			return err
		}
	}
	return nil
}

// s.executeClusterCommand runs only while the configuration lifecycle lock is held.
func (s *Server) executeClusterCommand(cmd cluster.Command) error {
	if cmd.Node != s.db.JsonDb.ClusterNode() {
		return errors.New("command belongs to another node")
	}
	var failure error
	switch cmd.Action {
	case "disconnect_client":
		if s.bridge != nil {
			s.bridge.DelClient(cmd.ObjectID)
		}
	case "update_client":
		if s.bridge == nil {
			failure = errors.New("bridge unavailable")
		} else {
			_, failure = s.bridge.RequestClientUpdate(cmd.ObjectID)
		}
	case "restart_task":
		if t, e := s.db.GetTask(cmd.ObjectID); e == nil && s.db.JsonDb.ClusterOwns(t.Node) {
			s.closeClusterTask(t.Id)
			s.applyClusterTask(t)
			if t.ApplyError != "" {
				failure = errors.New("resource could not start")
			}
		} else {
			failure = errors.New("resource unavailable on node")
		}
	case "stop_task":
		if t, e := s.db.GetTask(cmd.ObjectID); e == nil && s.db.JsonDb.ClusterOwns(t.Node) {
			s.closeClusterTask(cmd.ObjectID)
		} else {
			failure = errors.New("resource unavailable on node")
		}
	case "reset_flow":
		failure = resetClusterFlow(s.db.JsonDb, s.db.JsonDb.ClusterNode(), cmd.Kind, cmd.ObjectID)
		if failure == nil {
			failure = s.publishClusterRuntimeLocked()
		}
	default:
		failure = errors.New("unsupported node command")
	}
	return failure
}

func (s *Server) ClusterCommand(node, action, kind string, id int) (int64, error) {
	if node == "" {
		node = s.db.JsonDb.ClusterNode()
	}
	return s.db.JsonDb.ClusterBackendStore().Enqueue(node, action, kind, id, json.RawMessage(`{}`))
}

func (s *Server) setClusterTaskStatus(id int, status bool) error {
	t, err := s.db.GetTask(id)
	if err != nil {
		return err
	}
	copy := t.Clone()
	copy.Status = status
	return s.db.UpdateTask(copy)
}

// s.ClusterNodeView exposes transport-independent management information.
func (s *Server) ClusterNodeView() ([]cluster.Node, error) {
	return s.db.JsonDb.ClusterBackendStore().Nodes()
}

// resetClusterFlow changes this node's counters without writing shared configuration.
func resetClusterFlow(db *file.JsonDb, node, kind string, id int) error {
	owns := func(owner string) bool { return owner == "" || owner == node }
	missing := errors.New("resource unavailable on node")
	reset := func(flow *file.Flow) {
		if flow != nil {
			flow.ResetTraffic()
		}
	}
	switch kind {
	case "clients":
		value, ok := db.Clients.Load(id)
		if !ok {
			return missing
		}
		c := value.(*file.Client)
		reset(c.Flow)
		db.Tasks.Range(func(_, v any) bool {
			t := v.(*file.Tunnel)
			if owns(t.Node) && t.Client != nil && t.Client.Id == id {
				reset(t.Flow)
			}
			return true
		})
		db.Hosts.Range(func(_, v any) bool {
			h := v.(*file.Host)
			if owns(h.Node) && h.Client != nil && h.Client.Id == id {
				reset(h.Flow)
			}
			return true
		})
	case "tasks":
		value, ok := db.Tasks.Load(id)
		if !ok || !owns(value.(*file.Tunnel).Node) {
			return missing
		}
		reset(value.(*file.Tunnel).Flow)
	case "hosts":
		value, ok := db.Hosts.Load(id)
		if !ok || !owns(value.(*file.Host).Node) {
			return missing
		}
		reset(value.(*file.Host).Flow)
	case "global":
		if id != 0 {
			return missing
		}
		rate.SetGlobalTraffic(0, 0)
	default:
		return missing
	}
	return nil
}
