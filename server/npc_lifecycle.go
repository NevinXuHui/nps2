package server

import "github.com/djylb/nps/lib/file"

// NPC configuration events apply runtime only. A stale event cannot act on a
// replacement, and an enabled refresh must rebuild even when the pointer matches.
func (s *Server) restartNPCTask(task *file.Tunnel) {
	if task == nil {
		return
	}
	s.db.JsonDb.TaskLifecycleMu.Lock()
	defer s.db.JsonDb.TaskLifecycleMu.Unlock()
	current, ok := s.db.JsonDb.Tasks.Load(task.Id)
	if !ok || current != task || !s.db.JsonDb.ClusterOwns(task.Node) {
		return
	}
	s.closeTaskLocked(task.Id)
	s.applyTaskLocked(task)
}

func (s *Server) closeNPCTask(task *file.Tunnel) {
	if task == nil {
		return
	}
	s.db.JsonDb.TaskLifecycleMu.Lock()
	defer s.db.JsonDb.TaskLifecycleMu.Unlock()
	current, ok := s.db.JsonDb.Tasks.Load(task.Id)
	if !ok || current != task || !s.db.JsonDb.ClusterOwns(task.Node) {
		return
	}
	s.closeTaskLocked(task.Id)
	setTaskRuntime(task, false, false, nil)
}

func (s *Server) cleanupDisconnectedClient(snapshot *file.DisconnectedResources) {
	if snapshot == nil {
		return
	}
	s.db.JsonDb.TaskLifecycleMu.Lock()
	defer s.db.JsonDb.TaskLifecycleMu.Unlock()
	s.db.JsonDb.CleanupDisconnectedResources(snapshot, func() bool {
		_, online := s.bridge.Client.Load(snapshot.ClientID)
		return online
	}, s.closeTaskLocked, s.hostCache.Remove)
}
