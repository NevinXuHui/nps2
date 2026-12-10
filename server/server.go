package server

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/djylb/nps/bridge"
	"github.com/djylb/nps/lib/common"
	"github.com/djylb/nps/lib/conn"
	"github.com/djylb/nps/lib/file"
	"github.com/djylb/nps/lib/index"
	"github.com/djylb/nps/lib/logs"
	"github.com/djylb/nps/lib/rate"
	"github.com/djylb/nps/lib/servercfg"
	"github.com/djylb/nps/lib/version"
	"github.com/djylb/nps/server/connection"
	"github.com/djylb/nps/server/proxy"
	"github.com/djylb/nps/server/proxy/httpproxy"
	"github.com/djylb/nps/server/tool"
)

var (
	Bridge         *bridge.Bridge
	RunList        sync.Map //map[int]interface{}
	HttpProxyCache = index.NewAnyIntIndex()
)

const pingTimeout = 15 * time.Second

func init() {
	RunList = sync.Map{}
	tool.SetLookup(func(id int) (tool.Dialer, bool) {
		if v, ok := RunList.Load(id); ok {
			if svr, ok := v.(*proxy.TunnelModeServer); ok {
				if !strings.Contains(svr.Task.Target.TargetStr, "tunnel://") {
					return svr, true
				}
			}
		}
		return nil, false
	})
}

// InitFromDb init task from db
func InitFromDb() {
	cfg := servercfg.Current()
	if cfg.Feature.AllowLocalProxy {
		db := file.GetDb()
		if _, err := db.GetClient(-1); err != nil {
			local := new(file.Client)
			local.Id = -1
			local.Remark = "Local Proxy"
			local.Addr = "127.0.0.1"
			local.Cnf = new(file.Config)
			local.Flow = new(file.Flow)
			local.Flow.MarkClient()
			local.Rate = rate.NewRate(0)
			local.Rate.Start()
			local.NowConn = 0
			local.Status = true
			local.ConfigConnAllow = true
			local.Version = version.VERSION
			local.VerifyKey = "localproxy"
			db.JsonDb.Clients.Store(local.Id, local)
			logs.Info("Auto create local proxy client.")
		}
	}

	if file.ClusterEnabled() {
		file.GetDb().JsonDb.Hosts.Range(func(_, v any) bool {
			h := v.(*file.Host)
			if file.ClusterOwns(h.Node) {
				h.Lock()
				h.AppliedRevision = h.Revision
				h.Unlock()
			}
			return true
		})
	}
	//Add a public password
	if vkey := cfg.Runtime.PublicVKey; vkey != "" {
		c := file.NewClient(vkey, true, true)
		_ = file.GetDb().NewClient(c)
		RunList.Store(c.Id, nil)
		//RunList[c.Id] = nil
	}
	//Initialize services in server-side files
	file.GetDb().JsonDb.Tasks.Range(func(key, value interface{}) bool {
		if file.ClusterEnabled() && file.ClusterOwns(value.(*file.Tunnel).Node) {
			applyClusterTask(value.(*file.Tunnel))
		} else if value.(*file.Tunnel).Status && file.ClusterOwns(value.(*file.Tunnel).Node) {
			_ = AddTask(value.(*file.Tunnel))
		}
		return true
	})
}

// DealBridgeTask get bridge command
func DealBridgeTask() {
	cfg := servercfg.Current()
	for {
		select {
		case h := <-Bridge.OpenHost:
			if h != nil {
				HttpProxyCache.Remove(h.Id)
			}
		case t := <-Bridge.OpenTask:
			restartNPCTask(t)
		case t := <-Bridge.CloseTask:
			closeNPCTask(t)
		case snapshot := <-Bridge.CloseClient:
			cleanupDisconnectedClient(snapshot)
		//case tunnel := <-Bridge.OpenTask:
		//	_ = StartTask(tunnel.Id)
		case s := <-Bridge.SecretChan:
			if s != nil {
				logs.Trace("New secret connection, addr %v", s.Conn.Conn.RemoteAddr())
				if t := file.GetDb().GetTaskByMd5Password(s.Password); t != nil {
					if t.Status {
						allowLocalProxy := cfg.Feature.AllowLocalProxy
						allowSecretLink := cfg.Feature.AllowSecretLink
						allowSecretLocal := cfg.Feature.AllowSecretLocal
						go func() {
							_ = proxy.NewSecretServer(Bridge, t, allowLocalProxy, allowSecretLink, allowSecretLocal).HandleSecret(s.Conn)
						}()
					} else {
						_ = s.Conn.Close()
						logs.Trace("This key %s cannot be processed,status is close", s.Password)
					}
				} else {
					logs.Trace("This key %s cannot be processed", s.Password)
					_ = s.Conn.Close()
				}
			}
		}
	}
}

// StartNewServer start a new server
func StartNewServer(cnf *file.Tunnel, bridgeDisconnect int) {
	cfg := servercfg.Current()
	Bridge = bridge.NewTunnel(&RunList, bridgeDisconnect)
	startP2P(Bridge, cfg)
	go func() {
		if err := Bridge.StartTunnel(); err != nil {
			logs.Error("start server bridge error %v", err)
			os.Exit(1)
		}
	}()
	go DealBridgeTask()
	go dealClientFlow()
	if minute := cfg.Runtime.FlowStoreInterval; minute > 0 {
		go flowSession(time.Minute * time.Duration(minute))
	}
	InitDashboardData()
	// RunList owns the server; stopping the task closes it.
	//noinspection GoResourceLeak
	if svr := NewMode(Bridge, cnf); svr != nil {
		if err := svr.Start(); err != nil {
			logs.Error("%v", err)
		}
		RunList.Store(cnf.Id, svr)
		//RunList[cnf.Id] = svr
	} else {
		logs.Error("Incorrect startup mode %s", cnf.Mode)
	}
}

func dealClientFlow() {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for range ticker.C {
		dealClientData()
	}
}

func PingClient(id int, addr string) int {
	if id <= 0 {
		return 0
	}
	link := conn.NewLink("ping", "", false, false, addr, false)
	link.Option.NeedAck = true
	link.Option.Timeout = pingTimeout
	start := time.Now()
	target, err := Bridge.SendLinkInfo(id, link, nil)
	if err != nil {
		logs.Warn("get connection from client Id %d error %v", id, err)
		return -1
	}
	rtt := int(time.Since(start).Milliseconds())
	_ = target.Close()
	return rtt
}

// NewMode new a server by mode name
func NewMode(Bridge *bridge.Bridge, c *file.Tunnel) proxy.Service {
	var service proxy.Service
	cfg := servercfg.Current()
	allowLocalProxy := cfg.Feature.AllowLocalProxy
	switch c.Mode {
	case "tcp", "file":
		service = proxy.NewTunnelModeServer(proxy.ProcessTunnel, Bridge, c, allowLocalProxy)
	case "mixProxy", "socks5", "httpProxy":
		service = proxy.NewTunnelModeServer(proxy.ProcessMix, Bridge, c, allowLocalProxy)
		//service = proxy.NewSock5ModeServer(Bridge, c)
		//service = proxy.NewTunnelModeServer(proxy.ProcessHttp, Bridge, c)
	case "tcpTrans":
		service = proxy.NewTunnelModeServer(proxy.HandleTrans, Bridge, c, allowLocalProxy)
	case "udp":
		service = proxy.NewUdpModeServer(Bridge, c, allowLocalProxy)
	case "webServer":
		startClusterWorker()
		InitFromDb()
		startOfflineListenerWorker()
		t := &file.Tunnel{
			Port:   0,
			Mode:   "httpHostServer",
			Status: true,
		}
		_ = AddTask(t)
		service = NewWebServer(Bridge)
	case "httpHostServer":
		httpPort := connection.HttpPort
		httpsPort := connection.HttpsPort
		http3Port := connection.Http3Port
		// http cache settings are currently unused.
		addOrigin := cfg.Proxy.AddOriginHeader
		httpOnlyPass := cfg.Auth.HTTPOnlyPass
		service = httpproxy.NewHttpProxy(Bridge, c, httpPort, httpsPort, http3Port, httpOnlyPass, addOrigin, allowLocalProxy, HttpProxyCache)
	}
	return service
}

// StopServer stop server
func StopServer(id int) error {
	taskLifecycleMu.Lock()
	t, err := file.GetDb().GetTask(id)
	if err != nil {
		taskLifecycleMu.Unlock()
		return err
	}
	if file.ClusterEnabled() && !t.NoStore {
		taskLifecycleMu.Unlock()
		return setClusterTaskStatus(id, false)
	}
	defer taskLifecycleMu.Unlock()
	t.Lock()
	t.Status = false
	t.WaitingClient = false
	t.RunStatus = false
	t.Unlock()
	logs.Info("close port %d,remark %s,client id %d,task id %d", t.Port, t.Remark, t.ClientSnapshot().Id, t.Id)
	closeTaskLocked(id)
	return file.GetDb().UpdateTask(t)
}

// AddTask add task. Services that own a listening socket bind it before
// AddTask returns, so address errors are reported to the caller. NPC-dependent
// entries wait without binding while their client is absent from the bridge.
func AddTask(t *file.Tunnel) error {
	taskLifecycleMu.Lock()
	defer taskLifecycleMu.Unlock()
	err := addTaskLocked(t)
	if err != nil {
		setTaskRuntime(t, false, false, err)
	}
	return err
}

func addTaskLocked(t *file.Tunnel) error {
	if t.Id > 0 && !file.ClusterOwns(t.Node) {
		return nil
	}
	if current, ok := file.GetDb().JsonDb.Tasks.Load(t.Id); t.Id > 0 && (!ok || current != t) {
		return nil
	}
	t.RLock()
	enabled := t.Status
	t.RUnlock()
	if !enabled {
		return nil
	}
	if taskNeedsClient(t) && !taskClientOnline(t) {
		closeTaskLocked(t.Id)
		setTaskRuntime(t, false, true, nil)
		return nil
	}
	if existing, ok := RunList.Load(t.Id); ok {
		switch service := existing.(type) {
		case *proxy.TunnelModeServer:
			if service.Task == t {
				setTaskRuntime(t, true, false, nil)
				return nil
			}
		case *proxy.UdpModeServer:
			if service.Task == t {
				setTaskRuntime(t, true, false, nil)
				return nil
			}
		}
		closeTaskLocked(t.Id)
	}
	if t.Mode == "secret" || t.Mode == "p2p" {
		logs.Info("secret task %s start ", t.Remark)
		RunList.Store(t.Id, nil)
		return nil
	}
	if b := tool.TestTunnelPort(t); !b && t.Mode != "httpHostServer" {
		logs.Error("taskId %d start error port %d open failed", t.Id, t.Port)
		return errors.New("the port open error")
	}
	svr := NewMode(Bridge, t)
	if svr == nil {
		return errors.New("the mode is not correct")
	}
	if b, ok := svr.(proxy.Binder); ok {
		if err := b.Bind(); err != nil {
			logs.Error("taskId %d start error port %d open failed: %v", t.Id, t.Port, err)
			return err
		}
	}
	if old, loaded := RunList.Swap(t.Id, svr); loaded {
		if oldSvr, ok := old.(proxy.Service); ok {
			_ = oldSvr.Close()
		}
	}
	setTaskRuntime(t, true, false, nil)
	logs.Info("tunnel task %s start mode：%s port %d", t.Remark, t.Mode, t.Port)
	go func() {
		if err := svr.Start(); err != nil && !errors.Is(err, proxy.ErrServerClosed) {
			logs.Error("taskId %d start error %v", t.Id, err)
			taskLifecycleMu.Lock()
			if RunList.CompareAndDelete(t.Id, svr) {
				setTaskRuntime(t, false, false, err)
			}
			_ = svr.Close()
			taskLifecycleMu.Unlock()
		}
	}()
	return nil
}

// StartTask start task
func StartTask(id int) error {
	taskLifecycleMu.Lock()
	t, err := file.GetDb().GetTask(id)
	if err != nil {
		taskLifecycleMu.Unlock()
		return err
	}
	if file.ClusterEnabled() && !t.NoStore {
		taskLifecycleMu.Unlock()
		return setClusterTaskStatus(id, true)
	}
	defer taskLifecycleMu.Unlock()
	t.Lock()
	wasEnabled := t.Status
	t.Status = true
	t.Unlock()
	if err = addTaskLocked(t); err != nil {
		t.Lock()
		t.Status = wasEnabled
		t.Unlock()
		setTaskRuntime(t, false, false, err)
		return err
	}
	return file.GetDb().UpdateTask(t)
}

// DelTask delete task
func DelTask(id int) error {
	taskLifecycleMu.Lock()
	t, err := file.GetDb().GetTask(id)
	if err != nil {
		taskLifecycleMu.Unlock()
		return err
	}
	if file.ClusterEnabled() && !t.NoStore {
		taskLifecycleMu.Unlock()
		return file.GetDb().DelTask(id)
	}
	defer taskLifecycleMu.Unlock()
	closeTaskLocked(id)
	return file.GetDb().DelTask(id)
}

// DelTunnelAndHostByClientId delete all host and tasks by client id
func DelTunnelAndHostByClientId(clientId int, justDelNoStore bool) {
	var ids []int
	file.GetDb().JsonDb.Tasks.Range(func(key, value interface{}) bool {
		v := value.(*file.Tunnel)
		if justDelNoStore && !v.NoStore {
			return true
		}
		if v.ClientSnapshot().Id == clientId {
			ids = append(ids, v.Id)
		}
		return true
	})
	for _, id := range ids {
		_ = DelTask(id)
	}
	ids = ids[:0]
	file.GetDb().JsonDb.Hosts.Range(func(key, value interface{}) bool {
		v := value.(*file.Host)
		if justDelNoStore && !v.NoStore {
			return true
		}
		if v.ClientSnapshot().Id == clientId {
			ids = append(ids, v.Id)
		}
		return true
	})
	for _, id := range ids {
		HttpProxyCache.Remove(id)
		_ = file.GetDb().DelHost(id)
	}
}

// RequestClientUpdate asks the connected npc of client clientId to update
// themselves; it returns how many were asked.
func RequestClientUpdate(clientId int) (int, error) {
	if file.ClusterEnabled() {
		if c, e := file.GetDb().GetClient(clientId); e == nil && !file.ClusterOwns(c.Node) {
			_, e := ClusterCommand(c.Node, "update_client", "clients", clientId)
			return 0, e
		}
	}
	return Bridge.RequestClientUpdate(clientId)
}

// DelClientConnect close the client
func DelClientConnect(clientId int) {
	if file.ClusterEnabled() {
		if c, e := file.GetDb().GetClient(clientId); e == nil && !file.ClusterOwns(c.Node) {
			_, _ = ClusterCommand(c.Node, "disconnect_client", "clients", clientId)
			return
		}
	}
	Bridge.DelClient(clientId)
}

func dealClientData() {
	_ = file.ClusterWithLock(func() error { dealClientDataLocked(); return nil })
}

func dealClientDataLocked() {
	//logs.Info("dealClientData.........")
	file.GetDb().JsonDb.Clients.Range(func(key, value interface{}) bool {
		v := value.(*file.Client)
		if vv, ok := Bridge.Client.Load(v.Id); ok {
			v.MarkSeen(time.Now())
			cli := vv.(*bridge.Client)
			node, ok := cli.GetNodeByUUID(cli.LastUUID)
			var ver string
			if ok {
				ver = node.Version
			}
			count := cli.NodeCount()
			if count > 1 {
				ver = fmt.Sprintf("%s(%d)", ver, cli.NodeCount())
			}
			v.Lock()
			v.IsConnect = true
			v.Version = ver
			v.Unlock()
		} else if v.Id <= 0 {
			v.Lock()
			if servercfg.Current().Feature.AllowLocalProxy {
				v.IsConnect = v.Status
				v.Version = version.VERSION
				v.Mode = "local"
				v.LocalAddr = common.GetOutboundIP().String()
				// Add Local Client
				if _, exists := Bridge.Client.Load(v.Id); !exists && v.Status {
					Bridge.Client.Store(v.Id, bridge.NewClient(v.Id, bridge.NewNode("127.0.0.1", version.VERSION, version.GetLatestIndex())))
					logs.Debug("Inserted virtual client for ID %d", v.Id)
				}
			} else {
				v.IsConnect = false
			}
			v.Unlock()
		} else {
			v.Lock()
			v.IsConnect = false
			v.Unlock()
		}
		v.Lock()
		v.InletFlow = 0
		v.ExportFlow = 0
		v.Unlock()
		return true
	})
	file.GetDb().JsonDb.Hosts.Range(func(key, value interface{}) bool {
		h, ok := value.(*file.Host)
		if !ok || h == nil || !file.ClusterOwns(h.Node) {
			return true
		}
		client := h.ClientSnapshot()
		if client == nil {
			return true
		}
		c, err := file.GetDb().GetClient(client.Id)
		if err != nil {
			return true
		}
		f := h.Flow.Values()
		c.Lock()
		c.InletFlow += f.InletFlow
		c.ExportFlow += f.ExportFlow
		c.Unlock()
		return true
	})
	file.GetDb().JsonDb.Tasks.Range(func(key, value interface{}) bool {
		t, ok := value.(*file.Tunnel)
		if !ok || t == nil || !file.ClusterOwns(t.Node) {
			return true
		}
		client := t.ClientSnapshot()
		if client == nil {
			return true
		}
		c, err := file.GetDb().GetClient(client.Id)
		if err != nil {
			return true
		}
		f := t.Flow.Values()
		c.Lock()
		c.InletFlow += f.InletFlow
		c.ExportFlow += f.ExportFlow
		c.Unlock()
		return true
	})
	//return
}

// flowSession periodically persists flow counters and other runtime state.
func flowSession(m time.Duration) {
	ticker := time.NewTicker(m)
	defer ticker.Stop()
	for range ticker.C {
		storeAll()
	}
}

func storeAll() {
	if file.ClusterEnabled() {
		publishClusterRuntime()
		return
	}
	db := file.GetDb().JsonDb
	for _, store := range []func() error{db.StoreHostToJsonFile, db.StoreTasksToJsonFile, db.StoreClientsToJsonFile, db.StoreGlobalToJsonFile} {
		if err := store(); err != nil {
			logs.Error("%v", err)
		}
	}
}
