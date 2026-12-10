package server

import (
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/djylb/nps/lib/cluster"
	"github.com/djylb/nps/lib/file"
	"github.com/djylb/nps/lib/logs"
	"github.com/djylb/nps/lib/rate"
	"github.com/djylb/nps/server/proxy"
)

var clusterStart sync.Once

// closeClusterTask changes runtime only; desired state is committed separately.
func closeClusterTask(id int) {
	taskLifecycleMu.Lock()
	defer taskLifecycleMu.Unlock()
	closeTaskLocked(id)
}

func closeTaskLocked(id int) {
	if v, ok := RunList.LoadAndDelete(id); ok {
		if service, ok := v.(proxy.Service); ok {
			_ = service.Close()
		}
	}
}

func clusterTaskHooks() file.ClusterHooks {
	return file.ClusterHooks{
		Apply: func(apply func()) {
			taskLifecycleMu.Lock()
			defer taskLifecycleMu.Unlock()
			apply()
		},
		Before: func(kind string, id int) {
			switch kind {
			case "tasks":
				closeTaskLocked(id)
			case "hosts":
				HttpProxyCache.Remove(id)
			case "clients":
				if Bridge != nil {
					Bridge.DelClient(id)
				}
			}
		},
		After: func(kind string, id int, deleted bool) {
			if deleted {
				return
			}
			switch kind {
			case "tasks":
				if t, e := file.GetDb().GetTask(id); e == nil && file.ClusterOwns(t.Node) {
					applyTaskLocked(t)
				}
			case "hosts":
				if h, e := file.GetDb().GetHostById(id); e == nil && file.ClusterOwns(h.Node) {
					h.Lock()
					h.AppliedRevision = h.Revision
					h.ApplyError = ""
					h.Unlock()
				}
			}
		},
	}
}

func startClusterWorker() {
	if !file.ClusterEnabled() {
		return
	}
	clusterStart.Do(func() {
		file.SetClusterHooks(clusterTaskHooks())
		go func() {
			ticker := time.NewTicker(2 * time.Second)
			defer ticker.Stop()
			for range ticker.C {
				if err := file.ClusterSync(); err != nil {
					logs.Warn("cluster configuration sync unavailable")
					continue
				}
				if err := processClusterCommands(); err != nil {
					logs.Warn("cluster command sync unavailable")
				}
				dealClientData()
				publishClusterRuntime()
				if err := file.ClusterRefreshRuntime(); err != nil {
					logs.Warn("cluster runtime sync unavailable")
				}
			}
		}()
	})
}

func applyClusterTask(t *file.Tunnel) {
	taskLifecycleMu.Lock()
	defer taskLifecycleMu.Unlock()
	applyTaskLocked(t)
}

func applyTaskLocked(t *file.Tunnel) {
	if !file.ClusterOwns(t.Node) {
		return
	}
	if current, ok := file.GetDb().JsonDb.Tasks.Load(t.Id); t.Id > 0 && (!ok || current != t) {
		return
	}
	t.RLock()
	enabled := t.Status
	t.RUnlock()
	if !enabled {
		closeTaskLocked(t.Id)
		setTaskRuntime(t, false, false, nil)
		return
	}
	err := addTaskLocked(t)
	_, running := RunList.Load(t.Id)
	setTaskRuntime(t, running, taskNeedsClient(t) && !taskClientOnline(t), err)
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

func publishClusterRuntime() error {
	return file.ClusterWithLock(publishClusterRuntimeLocked)
}

func publishClusterRuntimeLocked() error {
	store := file.ClusterBackendStore()
	if store == nil {
		return nil
	}
	db := file.GetDb().JsonDb
	db.Tasks.Range(func(_, v any) bool {
		t := v.(*file.Tunnel)
		if file.ClusterOwns(t.Node) {
			t.Lock()
			_, t.RunStatus = RunList.Load(t.Id)
			t.Unlock()
		}
		return true
	})
	if err := store.Heartbeat(file.ClusterNode()); err != nil {
		logs.Warn("cluster heartbeat unavailable")
		return err
	}
	if err := store.PutRuntimes(file.ClusterRuntimeRows(db)); err != nil {
		logs.Warn("cluster runtime persistence unavailable")
		return err
	}
	return nil
}

func processClusterCommands() error {
	store := file.ClusterBackendStore()
	commands, err := store.ClaimCommands(20)
	if err != nil {
		return err
	}
	for _, cmd := range commands {
		if err := file.ClusterWithLock(func() error {
			message, err := executeClusterCommandOnce(cmd)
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

// executeClusterCommand runs only while the configuration lifecycle lock is held.
func executeClusterCommand(cmd cluster.Command) error {
	if cmd.Node != file.ClusterNode() {
		return errors.New("command belongs to another node")
	}
	var failure error
	switch cmd.Action {
	case "disconnect_client":
		if Bridge != nil {
			Bridge.DelClient(cmd.ObjectID)
		}
	case "update_client":
		if Bridge == nil {
			failure = errors.New("bridge unavailable")
		} else {
			_, failure = Bridge.RequestClientUpdate(cmd.ObjectID)
		}
	case "restart_task":
		if t, e := file.GetDb().GetTask(cmd.ObjectID); e == nil && file.ClusterOwns(t.Node) {
			closeClusterTask(t.Id)
			applyClusterTask(t)
			if t.ApplyError != "" {
				failure = errors.New("resource could not start")
			}
		} else {
			failure = errors.New("resource unavailable on node")
		}
	case "stop_task":
		if t, e := file.GetDb().GetTask(cmd.ObjectID); e == nil && file.ClusterOwns(t.Node) {
			closeClusterTask(cmd.ObjectID)
		} else {
			failure = errors.New("resource unavailable on node")
		}
	case "reset_flow":
		failure = resetClusterFlow(file.GetDb().JsonDb, file.ClusterNode(), cmd.Kind, cmd.ObjectID)
		if failure == nil {
			failure = publishClusterRuntimeLocked()
		}
	default:
		failure = errors.New("unsupported node command")
	}
	return failure
}

func ClusterCommand(node, action, kind string, id int) (int64, error) {
	if node == "" {
		node = file.ClusterNode()
	}
	return file.ClusterBackendStore().Enqueue(node, action, kind, id, json.RawMessage(`{}`))
}

func setClusterTaskStatus(id int, status bool) error {
	t, err := file.GetDb().GetTask(id)
	if err != nil {
		return err
	}
	copy := t.Clone()
	copy.Status = status
	return file.GetDb().UpdateTask(copy)
}

// ClusterNodeView exposes transport-independent management information.
func ClusterNodeView() ([]cluster.Node, error) { return file.ClusterBackendStore().Nodes() }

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
