package server

import (
	"sync"
	"time"

	"github.com/djylb/nps/lib/file"
	"github.com/djylb/nps/lib/servercfg"
)

// This lock only protects local lifecycle work, never remote configuration I/O.
// Cluster hooks hold it across close, replacement and apply so an offline sweep
// cannot reopen the old configuration between those operations.
var taskLifecycleMu = &file.TaskLifecycleMu
var offlineListenerStart sync.Once

func taskNeedsClient(t *file.Tunnel) bool {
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

func taskClientOnline(t *file.Tunnel) bool {
	client := t.ClientSnapshot()
	if client == nil || Bridge == nil {
		return false
	}
	_, online := Bridge.Client.Load(client.Id)
	return online
}

func reconcileOfflineListeners() {
	taskLifecycleMu.Lock()
	defer taskLifecycleMu.Unlock()
	file.GetDb().JsonDb.Tasks.Range(func(_, value any) bool {
		task := value.(*file.Tunnel)
		if file.ClusterOwns(task.Node) && taskNeedsClient(task) {
			applyTaskLocked(task)
		}
		return true
	})
}

func startOfflineListenerWorker() {
	offlineListenerStart.Do(func() {
		go func() {
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for range ticker.C {
				reconcileOfflineListeners()
			}
		}()
	})
}
