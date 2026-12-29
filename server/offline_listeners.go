package server

import (
	"context"
	"time"

	"github.com/djylb/nps/lib/file"
	"github.com/djylb/nps/lib/model"
	"github.com/djylb/nps/lib/servercfg"
)

func taskNeedsClient(t *file.Tunnel) bool {
	if t.Target != nil {
		if _, ok := model.ParseServiceTarget(t.Target.TargetStr); ok {
			return false
		}
	}
	switch t.Mode {
	case "tcp", "udp", "mixProxy", "socks5", "httpProxy", "tcpTrans":
	case "file":
		if t.Port <= 0 {
			return false
		}
	default:
		return false
	}
	client := t.ClientSnapshot()
	local := servercfg.Current().Feature.AllowLocalProxy && t.Target != nil && t.Target.LocalProxy
	return client != nil && client.Id > 0 && !local
}

func (s *Server) taskClientOnline(t *file.Tunnel) bool {
	client := t.ClientSnapshot()
	if client == nil || s.bridge == nil {
		return false
	}
	_, online := s.bridge.Client.Load(client.Id)
	return online
}

func (s *Server) reconcileOfflineListeners() {
	s.db.JsonDb.TaskLifecycleMu.Lock()
	defer s.db.JsonDb.TaskLifecycleMu.Unlock()
	s.db.JsonDb.Tasks.Range(func(_, value any) bool {
		task := value.(*file.Tunnel)
		if s.db.JsonDb.ClusterOwns(task.Node) && taskNeedsClient(task) {
			s.applyTaskLocked(task)
		}
		return true
	})
}

func (s *Server) offlineWorker(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.reconcileOfflineListeners()
		}
	}
}
