package file

import (
	"errors"
	"sync"

	"github.com/djylb/nps/lib/crypt"
)

// NPC registration and disconnect cleanup share a short local critical section.
// Callbacks must not perform persistence or acquire a server lifecycle lock.
var npcRegistrationMu sync.Mutex

// TaskLifecycleMu serializes local task state, NPC publication and listeners.
// Never hold this mutex across remote database I/O. Acquire it before registration.
var TaskLifecycleMu sync.Mutex

func WithNPCRegistration(operation func()) {
	npcRegistrationMu.Lock()
	defer npcRegistrationMu.Unlock()
	operation()
}

// DisconnectedResources identifies the exact objects present at disconnect.
// Reusing a numeric client/resource ID cannot make a later registration stale.
type DisconnectedResources struct {
	ClientID int
	Client   *Client
	Tasks    []*Tunnel
	Hosts    []*Host
}

// SnapshotDisconnectedResources requires WithNPCRegistration and performs no I/O.
func (s *JsonDb) SnapshotDisconnectedResources(id int) *DisconnectedResources {
	snapshot := &DisconnectedResources{ClientID: id}
	if value, ok := s.Clients.Load(id); ok && value.(*Client).NoStore {
		snapshot.Client = value.(*Client)
	}
	s.Tasks.Range(func(_, value any) bool {
		task := value.(*Tunnel)
		client := task.ClientSnapshot()
		if task.NoStore && client != nil && client.Id == id && ClusterOwns(task.Node) {
			snapshot.Tasks = append(snapshot.Tasks, task)
		}
		return true
	})
	s.Hosts.Range(func(_, value any) bool {
		host := value.(*Host)
		client := host.ClientSnapshot()
		if host.NoStore && client != nil && client.Id == id && ClusterOwns(host.Node) {
			snapshot.Hosts = append(snapshot.Hosts, host)
		}
		return true
	})
	return snapshot
}

// CleanupDisconnectedResources never writes durable configuration. The caller
// serializes listeners; registration stays excluded through identity checks,
// index removal and runtime closure. Returning online skips the old event.
func (s *JsonDb) CleanupDisconnectedResources(snapshot *DisconnectedResources, online func() bool, closeTask, closeHost func(int)) {
	if snapshot == nil {
		return
	}
	WithNPCRegistration(func() {
		if online() {
			return
		}
		for _, task := range snapshot.Tasks {
			if s.Tasks.CompareAndDelete(task.Id, task) {
				taskPasswordLock.Lock()
				releaseTaskPasswordLocked(task.Id)
				taskPasswordLock.Unlock()
				closeTask(task.Id)
			}
		}
		for _, host := range snapshot.Hosts {
			if s.Hosts.CompareAndDelete(host.Id, host) {
				HostIndex.Remove(host.Host, host.Id)
				closeHost(host.Id)
			}
		}
		if client := snapshot.Client; client != nil && s.Clients.CompareAndDelete(client.Id, client) {
			if client.Id > 0 {
				Blake2bVkeyIndex.Remove(crypt.Blake2b(client.VerifyKey))
			}
			if client.Rate != nil {
				client.Rate.Stop()
			}
		}
	})
}

// RefreshNPCTask publishes NPC configuration only for the expected generation.
// Clone under the lifecycle boundary so manual start/stop decisions are current.
func (s *DbUtils) RefreshNPCTask(current, update *Tunnel) (next *Tunnel, err error) {
	TaskLifecycleMu.Lock()
	defer TaskLifecycleMu.Unlock()
	WithNPCRegistration(func() {
		value, exists := s.JsonDb.Tasks.Load(current.Id)
		if !current.NoStore || !exists || value != current {
			err = errors.New("task registration changed")
			return
		}
		next = current.Clone()
		next.Flow = current.Flow
		next.Update(update)
		if err = reserveTaskPassword(next, false); err != nil {
			next = nil
			return
		}
		normalizeTask(next)
		next.RateLimits.adopt(&current.RateLimits)
		next.ControlGroup()
		s.JsonDb.Tasks.Store(next.Id, next)
	})
	return next, err
}

// RefreshNPCHost validates identity before cloning or touching shared runtime.
// The registration boundary also serializes manual host status and deletion.
func (s *DbUtils) RefreshNPCHost(current, update *Host) (next *Host, err error) {
	WithNPCRegistration(func() {
		value, exists := s.JsonDb.Hosts.Load(current.Id)
		if !current.NoStore || !exists || value != current {
			err = errors.New("host registration changed")
			return
		}
		next, err = ClusterCloneHost(current)
		if err != nil {
			return
		}
		next.Update(update)
		next.Client = current.ClientSnapshot()
		next.Flow = current.Flow
		next.RateLimits.adopt(&current.RateLimits)
		s.JsonDb.Hosts.Store(next.Id, next)
	})
	return next, err
}
