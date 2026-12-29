package file

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/djylb/nps/lib/acl"
	"github.com/djylb/nps/lib/cluster"
	"github.com/djylb/nps/lib/crypt"
	"github.com/djylb/nps/lib/rate"
)

type ClusterBackend interface {
	Snapshot() (cluster.Snapshot, error)
	ApplyBatch([]cluster.Change) ([]cluster.Record, error)
	AllocateID(string) (int, error)
	PutRuntimes([]cluster.Runtime) error
	Runtime() ([]cluster.Runtime, error)
	Heartbeat(string) error
	Nodes() ([]cluster.Node, error)
	Enqueue(string, string, string, int, json.RawMessage) (int64, error)
	ClaimCommands(int) ([]cluster.Command, error)
	FinishCommand(int64, string) error
	GetCommand(int64) (cluster.Command, error)
}

type ClusterHooks struct {
	// Apply serializes local replacement with listeners, after remote I/O completes.
	Apply  func(func())
	Before func(kind string, id int)
	After  func(kind string, id int, deleted bool)
}

type clusterPersistence struct {
	mu       sync.Mutex
	backend  ClusterBackend
	node     string
	records  map[string]cluster.Record
	revision int64
	hooks    ClusterHooks
}

// ConfigureCluster runs once at bootstrap, before any file database access.
func (s *JsonDb) ConfigureCluster(backend ClusterBackend, node string) error {
	snapshot, err := backend.Snapshot()
	if err != nil {
		return err
	}
	if err = validateClusterRecords(nil, snapshot.Records); err != nil {
		return err
	}
	p := &clusterPersistence{backend: backend, node: node, records: map[string]cluster.Record{}, revision: snapshot.Revision}
	for _, r := range snapshot.Records {
		r = canonicalRecord(r)
		p.records[clusterKey(r.Kind, r.ID)] = r
	}
	s.clusterState = p
	s.SetPersistence(p)
	return nil
}

func (s *JsonDb) ClusterEnabled() bool { return s.clusterState != nil }
func (s *JsonDb) ClusterNode() string {
	if s.clusterState == nil {
		return ""
	}
	return s.clusterState.node
}
func (s *JsonDb) ClusterBackendStore() ClusterBackend {
	if s.clusterState == nil {
		return nil
	}
	return s.clusterState.backend
}
func (s *JsonDb) SetClusterHooks(h ClusterHooks) {
	if s.clusterState != nil {
		s.clusterState.hooks = h
	}
}

// ClusterWithLock serializes owner runtime operations with committed configuration hooks.
// Callbacks must not call configuration writers or take this lock again.
func (s *JsonDb) ClusterWithLock(operation func() error) error {
	p := s.clusterState
	if p == nil {
		return operation()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return operation()
}
func clusterKey(kind string, id int) string { return kind + ":" + strconv.Itoa(id) }

func canonicalRecord(r cluster.Record) cluster.Record {
	var fields any
	decoder := json.NewDecoder(bytes.NewReader(r.Data))
	decoder.UseNumber()
	if decoder.Decode(&fields) == nil && fields != nil {
		r.Data, _ = json.Marshal(fields)
	}
	return r
}

func injectClusterMetadata(r cluster.Record) []byte {
	var fields map[string]json.RawMessage
	_ = json.Unmarshal(r.Data, &fields)
	fields["Node"], _ = json.Marshal(r.Node)
	fields["Revision"], _ = json.Marshal(r.Version)
	b, _ := json.Marshal(fields)
	return b
}

func (p *clusterPersistence) Load(kind string) ([]byte, error) {
	items := []json.RawMessage{}
	for _, r := range p.records {
		if r.Kind == kind && !r.Deleted {
			items = append(items, injectClusterMetadata(r))
		}
	}
	if kind == "global" {
		if len(items) == 0 {
			return []byte(`{}`), nil
		}
		return items[0], nil
	}
	if kind == "clients" {
		// Remote local-proxy resources also need an ID-only reference on this node.
		items = append(items, json.RawMessage(`{"Id":-1,"VerifyKey":"localproxy","Remark":"Local Proxy","NoStore":true,"Status":true,"Cnf":{},"Flow":{}}`))
	}
	return json.Marshal(items)
}

func (p *clusterPersistence) Save(string, []byte) error {
	return errors.New("cluster snapshot writes are disabled; save a versioned record")
}

func (s *JsonDb) ClusterAllocateID(kind string) int32 {
	if s.clusterState == nil {
		return 0
	}
	id, err := s.clusterState.backend.AllocateID(kind)
	if err != nil || id <= 0 || id > 2147483647 {
		return 0
	}
	return int32(id)
}

func objectMetadata(value any) (id int, node string, revision int64, ephemeral bool) {
	switch v := value.(type) {
	case *Client:
		return v.Id, v.Node, v.Revision, v.NoStore || v.Id == -1
	case *Tunnel:
		return v.Id, v.Node, v.Revision, v.NoStore
	case *Host:
		return v.Id, v.Node, v.Revision, v.NoStore
	case *Glob:
		return 0, v.Node, v.Revision, false
	}
	return
}

func setObjectMetadata(value any, r cluster.Record) {
	switch v := value.(type) {
	case *Client:
		v.Node, v.Revision = r.Node, r.Version
	case *Tunnel:
		v.Node, v.Revision = r.Node, r.Version
	case *Host:
		v.Node, v.Revision = r.Node, r.Version
	case *Glob:
		v.Node, v.Revision = r.Node, r.Version
	}
}

func (s *JsonDb) clusterObject(kind string, id int) any {
	switch kind {
	case "clients":
		v, _ := s.Clients.Load(id)
		return v
	case "tasks":
		v, _ := s.Tasks.Load(id)
		return v
	case "hosts":
		v, _ := s.Hosts.Load(id)
		return v
	case "global":
		return s.Global
	}
	return nil
}

// ClusterSave commits before replacing runtime-visible configuration.
func (s *JsonDb) ClusterSave(kind string, value any) error {
	p := s.clusterState
	if p == nil {
		return errors.New("cluster storage is disabled")
	}
	id, node, version, ephemeral := objectMetadata(value)
	if ephemeral {
		if kind == "clients" {
			b, err := json.Marshal(value)
			if err != nil {
				return err
			}
			p.mu.Lock()
			defer p.mu.Unlock()
			p.merge(s, cluster.Record{Kind: kind, ID: id, Node: p.node, Data: b})
		}
		return nil
	}
	if kind != "global" && id <= 0 {
		return errors.New("cannot allocate cluster object ID")
	}
	if node == "" {
		node = p.node
	}
	if h, ok := value.(*Host); ok {
		normalizeHost(h)
	}
	if kind == "tasks" {
		if task, ok := value.(*Tunnel); ok && (task.Mode == "secret" || task.Mode == "p2p") && task.Password == "" {
			task.Password = crypt.GetRandomString(16, task.Id)
		}
	}
	data, err := ClusterConfig(kind, value)
	if err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if existing, ok := p.records[clusterKey(kind, id)]; ok && existing.Node != node {
		return errors.New("cluster resource owner cannot change")
	}
	if kind == "hosts" && (&DbUtils{JsonDb: s}).IsHostExist(value.(*Host)) {
		return errors.New("host has exist")
	}
	if err := validateClusterRecords(s, []cluster.Record{{Kind: kind, ID: id, Node: node, Data: data}}); err != nil {
		return err
	}
	changes := []cluster.Change{{Kind: kind, ID: id, Node: node, Expected: version, Data: data}}
	result, err := p.backend.ApplyBatch(changes)
	if err != nil {
		return err
	}
	setObjectMetadata(value, result[0])
	return p.apply(s, result)
}

func (s *JsonDb) ClusterDelete(kind string, id int) error {
	return s.clusterDelete(kind, id, 0, false)
}

// ClusterDeleteExpected binds management deletion to the version shown to the user.
func (s *JsonDb) ClusterDeleteExpected(kind string, id int, expected int64) error {
	return s.clusterDelete(kind, id, expected, true)
}

func (s *JsonDb) clusterDelete(kind string, id int, expected int64, checkExpected bool) error {
	p := s.clusterState
	p.mu.Lock()
	defer p.mu.Unlock()
	r, ok := p.records[clusterKey(kind, id)]
	if !ok {
		return cluster.ErrNotFound
	}
	if checkExpected && (expected <= 0 || r.Version != expected) {
		return cluster.ErrConflict
	}
	changes := []cluster.Change{}
	if kind == "clients" {
		for _, child := range p.records {
			if child.Kind != "tasks" && child.Kind != "hosts" {
				continue
			}
			var ref struct{ Client struct{ Id int } }
			if json.Unmarshal(child.Data, &ref) == nil && ref.Client.Id == id {
				changes = append(changes, cluster.Change{Kind: child.Kind, ID: child.ID, Node: child.Node, Expected: child.Version, Delete: true})
			}
		}
	}
	changes = append(changes, cluster.Change{Kind: kind, ID: id, Node: r.Node, Expected: r.Version, Delete: true})
	result, err := p.backend.ApplyBatch(changes)
	if err != nil {
		return err
	}
	return p.apply(s, result)
}

// ClusterFlush is a compatibility path for older bulk mutation callers.
// The periodic runtime writer never calls it in cluster mode.
func (s *JsonDb) ClusterFlush(kind string) error {
	p := s.clusterState
	p.mu.Lock()
	defer p.mu.Unlock()
	changes := []cluster.Change{}
	for _, old := range p.records {
		if old.Kind != kind {
			continue
		}
		value := s.clusterObject(kind, old.ID)
		if value == nil {
			continue
		}
		b, err := ClusterConfig(kind, value)
		if err != nil {
			return err
		}
		if bytes.Equal(canonicalRecord(cluster.Record{Data: b}).Data, old.Data) {
			continue
		}
		changes = append(changes, cluster.Change{Kind: kind, ID: old.ID, Node: old.Node, Expected: old.Version, Data: b})
	}
	if len(changes) == 0 {
		return nil
	}
	result, err := p.backend.ApplyBatch(changes)
	if err != nil {
		// Undo compatibility callers' in-place edits from the last confirmed records.
		for _, change := range changes {
			p.merge(s, p.records[clusterKey(change.Kind, change.ID)])
		}
		return err
	}
	return p.apply(s, result)
}

func (s *JsonDb) ClusterSync() error {
	p := s.clusterState
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	snapshot, err := p.backend.Snapshot()
	if err != nil {
		return err
	}
	next := map[string]cluster.Record{}
	changes := []cluster.Record{}
	for _, r := range snapshot.Records {
		r = canonicalRecord(r)
		key := clusterKey(r.Kind, r.ID)
		next[key] = r
		if old, ok := p.records[key]; !ok || old.Version != r.Version {
			changes = append(changes, r)
		}
	}
	for key, r := range p.records {
		if _, ok := next[key]; !ok {
			r.Deleted = true
			changes = append(changes, r)
		}
	}
	if err := p.apply(s, changes); err != nil {
		return err
	}
	p.revision = snapshot.Revision
	return nil
}

func (p *clusterPersistence) apply(s *JsonDb, records []cluster.Record) error {
	if err := validateClusterRecords(s, records); err != nil {
		return err
	}
	priority := func(r cluster.Record) int {
		if r.Deleted {
			if r.Kind == "clients" {
				return 1
			}
			return 0
		}
		if r.Kind == "clients" {
			return 2
		}
		return 3
	}
	sort.SliceStable(records, func(i, j int) bool { return priority(records[i]) < priority(records[j]) })
	apply := func() {
		for _, r := range records {
			r = canonicalRecord(r)
			if p.hooks.Before != nil {
				p.hooks.Before(r.Kind, r.ID)
			}
			p.merge(s, r)
			if r.Deleted {
				delete(p.records, clusterKey(r.Kind, r.ID))
			} else {
				p.records[clusterKey(r.Kind, r.ID)] = r
			}
		}
		for _, r := range records {
			if p.hooks.After != nil {
				p.hooks.After(r.Kind, r.ID, r.Deleted)
			}
		}
	}
	if p.hooks.Apply != nil {
		p.hooks.Apply(apply)
	} else {
		apply()
	}
	return nil
}

// Validate a complete change set before replacing indexes or stopping listeners.
func validateClusterRecords(s *JsonDb, records []cluster.Record) error {
	clients := map[int]bool{-1: true}
	if s != nil {
		s.Clients.Range(func(k, v any) bool { clients[k.(int)] = true; return true })
	}
	for _, r := range records {
		if r.Kind == "clients" {
			clients[r.ID] = !r.Deleted
		}
	}
	invalid := errors.New("invalid shared configuration or missing client reference")
	for _, r := range records {
		if r.Deleted {
			continue
		}
		switch r.Kind {
		case "clients":
			var c Client
			if json.Unmarshal(r.Data, &c) != nil || c.Id != r.ID {
				return invalid
			}
		case "tasks":
			var t Tunnel
			if json.Unmarshal(r.Data, &t) != nil || t.Id != r.ID || t.Client == nil || !clients[t.Client.Id] {
				return invalid
			}
		case "hosts":
			var h Host
			if json.Unmarshal(r.Data, &h) != nil || h.Id != r.ID || h.Client == nil || !clients[h.Client.Id] {
				return invalid
			}
		case "global":
			var g Glob
			if json.Unmarshal(r.Data, &g) != nil {
				return invalid
			}
		default:
			return invalid
		}
	}
	return nil
}

func (p *clusterPersistence) merge(s *JsonDb, r cluster.Record) {
	if r.Deleted {
		switch r.Kind {
		case "clients":
			if old, ok := s.Clients.Load(r.ID); ok {
				c := old.(*Client)
				s.vkeyIndex.Remove(crypt.Blake2b(c.VerifyKey))
				if c.Rate != nil {
					c.Rate.Stop()
				}
			}
			s.Clients.Delete(r.ID)
		case "tasks":
			if _, ok := s.Tasks.Load(r.ID); ok {
				s.taskPasswords.release(r.ID)

			}
			s.Tasks.Delete(r.ID)
			s.indexTunnel(r.ID)
		case "hosts":
			if old, ok := s.Hosts.Load(r.ID); ok {
				s.hostIndex.Remove(old.(*Host).Host, r.ID)
				s.routes.Delete(r.ID)

			}
			s.Hosts.Delete(r.ID)
			s.indexHost(r.ID)
		}
		return
	}
	b := injectClusterMetadata(r)
	switch r.Kind {
	case "clients":
		c := new(Client)
		if json.Unmarshal(b, c) != nil {
			return
		}
		if c.Cnf == nil {
			c.Cnf = new(Config)
		}
		if c.Flow == nil {
			c.Flow = new(Flow)
		}
		if old, ok := s.Clients.Load(c.Id); ok {
			v := old.(*Client)
			v.RLock()
			f := c.Flow.Values()
			if v.Flow != nil {
				c.Flow = v.Flow
			}
			c.Flow.SetLimits(f.FlowLimit, f.TimeLimit)
			c.Rate = v.Rate
			c.ConnectionHistory = v.ConnectionHistory
			c.IsConnect = v.IsConnect
			c.Addr = v.Addr
			c.LocalAddr = v.LocalAddr
			c.Version = v.Version
			c.LastOnlineTime = v.LastOnlineTime
			c.InletFlow.Store(v.InletFlow.Load())
			c.ExportFlow.Store(v.ExportFlow.Load())
			c.Nodes = append([]ClusterNodeStatus(nil), v.Nodes...)
			s.vkeyIndex.Remove(crypt.Blake2b(v.VerifyKey))
			v.RUnlock()
		}
		if c.ConnectionHistory == nil {
			c.ConnectionHistory = new(ConnectionHistory)
		}
		if c.Rate == nil {
			c.Rate = rate.NewRate(int64(c.RateLimit) * 1024)
		} else {
			c.Rate.ResetLimit(int64(c.RateLimit) * 1024)
		}
		c.Rate.Start()
		c.Flow.MarkClient()
		c.CompileSourceLists(acl.ScopeUser, clientOwner(c))
		s.Clients.Store(c.Id, c)
		s.vkeyIndex.Add(crypt.Blake2b(c.VerifyKey), c.Id)
		s.Tasks.Range(func(_, v any) bool {
			t := v.(*Tunnel)
			t.Lock()
			if t.Client != nil && t.Client.Id == c.Id {
				t.Client = c
			}
			t.Unlock()
			return true
		})
		s.Hosts.Range(func(_, v any) bool {
			h := v.(*Host)
			h.Lock()
			if h.Client != nil && h.Client.Id == c.Id {
				h.Client = c
			}
			h.Unlock()
			return true
		})
	case "tasks":
		t := new(Tunnel)
		if json.Unmarshal(b, t) != nil {
			return
		}
		if t.Client == nil {
			return
		}
		c, err := s.GetClient(t.Client.Id)
		if err != nil {
			return
		}
		t.Client = c
		if t.Flow == nil {
			t.Flow = new(Flow)
		}
		if t.Target == nil {
			t.Target = new(Target)
		}
		if old, ok := s.Tasks.Load(t.Id); ok {
			v := old.(*Tunnel)
			f := t.Flow.Values()
			if v.Flow != nil {
				t.Flow = v.Flow
			}
			t.Flow.SetLimits(f.FlowLimit, f.TimeLimit)
			t.AdoptRuntime(v)
			s.taskPasswords.release(v.Id)
		}
		normalizeTask(t)
		_ = s.taskPasswords.reserve(t, false)
		s.Tasks.Store(t.Id, t)
		s.indexTunnel(t.Id)
	case "hosts":
		h := new(Host)
		if json.Unmarshal(b, h) != nil {
			return
		}
		if h.Client == nil {
			return
		}
		c, err := s.GetClient(h.Client.Id)
		if err != nil {
			return
		}
		h.Client = c
		normalizeHost(h)
		if h.Flow == nil {
			h.Flow = new(Flow)
		}
		if h.Target == nil {
			h.Target = new(Target)
		}
		if old, ok := s.Hosts.Load(h.Id); ok {
			v := old.(*Host)
			f := h.Flow.Values()
			if v.Flow != nil {
				h.Flow = v.Flow
			}
			h.Flow.SetLimits(f.FlowLimit, f.TimeLimit)
			h.AdoptRuntime(v)
			s.hostIndex.Remove(v.Host, v.Id)
		}
		h.CompileSourceLists(acl.ScopeUser, hostOwner(h))
		s.Hosts.Store(h.Id, h)
		s.hostIndex.Add(h.Host, h.Id)
		s.indexHost(h.Id)
		s.compileRoute(h)
	case "global":
		g := new(Glob)
		if json.Unmarshal(b, g) != nil {
			return
		}
		g.CompileSourceLists(acl.ScopeGlobal, "node "+p.node)
		g.ApplyLimits()
		s.Global = g
	}
}

func ClusterCloneClient(c *Client) (*Client, error) {
	c.RLock()
	b, e := json.Marshal(c)
	c.RUnlock()
	if e != nil {
		return nil, e
	}
	v := new(Client)
	e = json.Unmarshal(b, v)
	return v, e
}
func ClusterCloneHost(h *Host) (*Host, error) {
	h.RLock()
	if h.Client != nil {
		h.Client.RLock()
	}
	b, e := json.Marshal(h)
	if h.Client != nil {
		h.Client.RUnlock()
	}
	h.RUnlock()
	if e != nil {
		return nil, e
	}
	v := new(Host)
	e = json.Unmarshal(b, v)
	return v, e
}

func (s *JsonDb) ClusterOwns(node string) bool {
	return !s.ClusterEnabled() || node == "" || node == s.ClusterNode()
}

func ClusterRuntimeRows(db *JsonDb) []cluster.Runtime {
	rows := []cluster.Runtime{}
	add := func(kind string, id int, value any) {
		b, e := json.Marshal(value)
		if e == nil {
			rows = append(rows, cluster.Runtime{Kind: kind, ID: id, Data: b})
		}
	}
	db.Clients.Range(func(_, v any) bool {
		c := v.(*Client)
		c.RLock()
		if c.Id > 0 {
			add("clients", c.Id, map[string]any{"IsConnect": c.IsConnect, "Addr": c.Addr, "LocalAddr": c.LocalAddr, "Version": c.Version, "LastOnlineTime": c.LastOnlineTime, "ConnectionHistory": c.ConnectionHistory, "Flow": c.Flow, "InletFlow": c.InletFlow.Load(), "ExportFlow": c.ExportFlow.Load()})
		}
		c.RUnlock()
		return true
	})
	db.Tasks.Range(func(_, v any) bool {
		t := v.(*Tunnel)
		t.RLock()
		if !t.NoStore && db.ClusterOwns(t.Node) {
			add("tasks", t.Id, map[string]any{"Flow": t.Flow, "RunStatus": t.RunStatus, "WaitingClient": t.WaitingClient, "AppliedRevision": t.AppliedRevision, "ApplyError": t.ApplyError})
		}
		t.RUnlock()
		return true
	})
	db.Hosts.Range(func(_, v any) bool {
		h := v.(*Host)
		h.RLock()
		if !h.NoStore && db.ClusterOwns(h.Node) {
			add("hosts", h.Id, map[string]any{"Flow": h.Flow, "AppliedRevision": h.AppliedRevision, "ApplyError": h.ApplyError})
		}
		h.RUnlock()
		return true
	})
	in, out := rate.GlobalTraffic()
	add("global", 0, map[string]any{"InletFlow": in, "ExportFlow": out})
	return rows
}

func (s *JsonDb) ClusterRestoreRuntime() error {
	p := s.clusterState
	if p == nil {
		return nil
	}
	rows, err := p.backend.Runtime()
	if err != nil {
		return err
	}
	db := s
	for _, r := range rows {
		if r.Node != p.node {
			continue
		}
		var v struct {
			Flow                  *Flow
			ConnectionHistory     *ConnectionHistory
			LastOnlineTime        string
			InletFlow, ExportFlow int64
		}
		if json.Unmarshal(r.Data, &v) != nil {
			continue
		}
		switch r.Kind {
		case "clients":
			if o, ok := db.Clients.Load(r.ID); ok {
				c := o.(*Client)
				if v.Flow != nil {
					f := v.Flow.Values()
					c.Flow.Add(f.InletFlow, f.ExportFlow)
				}
				c.ConnectionHistory = v.ConnectionHistory
				if c.ConnectionHistory == nil {
					c.ConnectionHistory = new(ConnectionHistory)
				}
				c.LastOnlineTime = v.LastOnlineTime
			}
		case "tasks":
			if o, ok := db.Tasks.Load(r.ID); ok && v.Flow != nil {
				f := v.Flow.Values()
				o.(*Tunnel).Flow.Add(f.InletFlow, f.ExportFlow)
			}
		case "hosts":
			if o, ok := db.Hosts.Load(r.ID); ok && v.Flow != nil {
				f := v.Flow.Values()
				o.(*Host).Flow.Add(f.InletFlow, f.ExportFlow)
			}
		case "global":
			rate.SetGlobalTraffic(v.InletFlow, v.ExportFlow)
		}
	}
	return nil
}

func (s *JsonDb) ClusterRefreshRuntime() error {
	p := s.clusterState
	if p == nil {
		return nil
	}
	rows, err := p.backend.Runtime()
	if err != nil {
		return err
	}
	db := s
	statuses := map[int][]ClusterNodeStatus{}
	for _, r := range rows {
		if r.Kind == "clients" {
			var v struct {
				IsConnect             bool
				Addr, Version         string
				Flow                  *Flow
				InletFlow, ExportFlow int64
			}
			if json.Unmarshal(r.Data, &v) != nil {
				continue
			}
			statuses[r.ID] = append(statuses[r.ID], ClusterNodeStatus{Node: r.Node, Online: v.IsConnect && time.Since(r.Updated) < 30*time.Second, Addr: v.Addr, Version: v.Version, InletFlow: v.InletFlow, ExportFlow: v.ExportFlow, Updated: r.Updated})
		}
		if r.Node != p.node && (r.Kind == "tasks" || r.Kind == "hosts") {
			var v struct {
				RunStatus       bool
				WaitingClient   bool
				AppliedRevision int64
				ApplyError      string
				Flow            *Flow
			}
			if json.Unmarshal(r.Data, &v) != nil {
				continue
			}
			if r.Kind == "tasks" {
				if o, ok := db.Tasks.Load(r.ID); ok {
					t := o.(*Tunnel)
					if t.Node == r.Node {
						t.Lock()
						if v.Flow != nil && t.Flow != nil {
							f := v.Flow.Values()
							t.Flow.Lock()
							t.Flow.InletFlow = f.InletFlow
							t.Flow.ExportFlow = f.ExportFlow
							t.Flow.Unlock()
						}
						t.AppliedRevision = v.AppliedRevision
						t.ApplyError = v.ApplyError
						t.RunStatus = v.RunStatus && time.Since(r.Updated) < 30*time.Second
						t.WaitingClient = v.WaitingClient && time.Since(r.Updated) < 30*time.Second
						t.Unlock()
					}
				}
			}
			if r.Kind == "hosts" {
				if o, ok := db.Hosts.Load(r.ID); ok {
					h := o.(*Host)
					if h.Node == r.Node {
						h.Lock()
						if v.Flow != nil && h.Flow != nil {
							f := v.Flow.Values()
							h.Flow.Lock()
							h.Flow.InletFlow = f.InletFlow
							h.Flow.ExportFlow = f.ExportFlow
							h.Flow.Unlock()
						}
						h.AppliedRevision = v.AppliedRevision
						h.ApplyError = v.ApplyError
						h.Unlock()
					}
				}
			}
		}
	}
	db.Clients.Range(func(_, v any) bool { c := v.(*Client); c.Lock(); c.Nodes = statuses[c.Id]; c.Unlock(); return true })
	return nil
}

func ClusterConfigEqual(kind string, value any, r cluster.Record) bool {
	b, e := ClusterConfig(kind, value)
	return e == nil && bytes.Equal(canonicalRecord(cluster.Record{Data: b}).Data, canonicalRecord(r).Data)
}

func (s *JsonDb) ClusterRecordSummary() string {
	if s.clusterState == nil {
		return "disabled"
	}
	return fmt.Sprintf("node=%s", s.ClusterNode())
}

func normalizeHost(h *Host) {
	if h.Location == "" {
		h.Location = "/"
	}
	h.CertType = crypt.GetCertType(h.CertFile)
	h.CertHash = crypt.FNV1a64(h.CertType, h.CertFile, h.KeyFile)
}
