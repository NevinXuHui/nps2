package server

import "github.com/djylb/nps/lib/file"

// NPC configuration events apply runtime only. A stale event cannot act on a
// replacement, and an enabled refresh must rebuild even when the pointer matches.
func restartNPCTask(task *file.Tunnel) {
	if task == nil {
		return
	}
	taskLifecycleMu.Lock()
	defer taskLifecycleMu.Unlock()
	current, ok := file.GetDb().JsonDb.Tasks.Load(task.Id)
	if !ok || current != task || !file.ClusterOwns(task.Node) {
		return
	}
	closeTaskLocked(task.Id)
	applyTaskLocked(task)
}

func closeNPCTask(task *file.Tunnel) {
	if task == nil {
		return
	}
	taskLifecycleMu.Lock()
	defer taskLifecycleMu.Unlock()
	current, ok := file.GetDb().JsonDb.Tasks.Load(task.Id)
	if !ok || current != task || !file.ClusterOwns(task.Node) {
		return
	}
	closeTaskLocked(task.Id)
	setTaskRuntime(task, false, false, nil)
}

func cleanupDisconnectedClient(snapshot *file.DisconnectedResources) {
	if snapshot == nil {
		return
	}
	taskLifecycleMu.Lock()
	defer taskLifecycleMu.Unlock()
	file.GetDb().JsonDb.CleanupDisconnectedResources(snapshot, func() bool {
		_, online := Bridge.Client.Load(snapshot.ClientID)
		return online
	}, closeTaskLocked, HttpProxyCache.Remove)
}
