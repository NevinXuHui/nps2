package api

import (
	"context"
	"time"

	"github.com/djylb/nps/lib/common"
	"github.com/djylb/nps/lib/file"
	"github.com/djylb/nps/lib/storage"
)

func (a *App) databaseDefaults() (storage.Settings, string) {
	cfg := a.currentConfig()
	return storage.Settings{Driver: cfg.Storage.Driver, DSN: cfg.Storage.DSN}, cfg.Storage.DSNEnv
}

func (a *App) DatabaseConfig(c Context) {
	defaults, envName := a.databaseDefaults()
	saved, err := storage.Resolve(common.GetRunPath(), defaults, envName)
	if err != nil {
		c.RespondJSON(500, map[string]string{"error": "无法读取数据库配置，请检查服务端配置文件"})
		return
	}
	active, ok := storage.Active()
	if !ok {
		active = saved
	}
	activeView, err1 := storage.Describe(active)
	savedView, err2 := storage.Describe(saved)
	if err1 != nil || err2 != nil {
		c.RespondJSON(500, map[string]string{"error": "当前连接格式无法显示，请检查服务端配置"})
		return
	}
	cluster := file.ClusterEnabled()
	if cluster {
		activeView.Editable, savedView.Editable = false, false
	}
	c.RespondJSON(200, map[string]any{"active": activeView, "saved": savedView, "restart_required": !storage.Equivalent(active, saved), "cluster": cluster, "read_only": cluster, "node": file.ClusterNode()})
}

func databaseInput(c Context) storage.ConnectionInput {
	return storage.ConnectionInput{Driver: requestString(c, "driver"), Host: requestString(c, "host"), Port: requestIntValue(c, "port"), Database: requestString(c, "database"), Username: requestString(c, "username"), Password: requestString(c, "password"), TLS: requestString(c, "tls"), ClearPassword: requestBoolValue(c, "clear_password")}
}

func (a *App) TestDatabase(c Context) { a.configureDatabase(c, false) }
func (a *App) SaveDatabase(c Context) { a.configureDatabase(c, true) }
func (a *App) configureDatabase(c Context, save bool) {
	if file.ClusterEnabled() {
		c.RespondJSON(409, map[string]string{"error": "集群模式下禁止在线修改或切换数据库连接"})
		return
	}

	defaults, envName := a.databaseDefaults()
	ctx, cancel := context.WithTimeout(c.BaseContext(), 7*time.Second)
	defer cancel()
	next, err := storage.Configure(ctx, common.GetRunPath(), defaults, envName, databaseInput(c), save)
	if err != nil {
		c.RespondJSON(400, map[string]string{"error": err.Error()})
		return
	}
	active, ok := storage.Active()
	if !ok {
		active = defaults
	}
	message := "连接成功（未修改数据表）"
	if next.Driver == "file" {
		message = "文件存储无需数据库连接"
	}
	if save {
		message = "配置已保存，重启远程管理服务 后生效；未自动迁移数据"
		a.Emit(c, Event{Name: "database.configuration.saved", Resource: "database", Action: "save"})
	}
	c.RespondJSON(200, map[string]any{"message": message, "restart_required": save && !storage.Equivalent(active, next)})
}
