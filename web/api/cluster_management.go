package api

import (
	"errors"
	"strconv"

	"github.com/djylb/nps/lib/cluster"
	"github.com/djylb/nps/lib/file"
	"github.com/djylb/nps/server"
	webservice "github.com/djylb/nps/web/service"
)

func requestExpectedRevision(c Context) int64 {
	revision, err := strconv.ParseInt(requestString(c, "expected_revision"), 10, 64)
	if err != nil || revision < 0 {
		return -1
	}
	return revision
}

func respondClusterMutationError(c Context, err error) {
	if errors.Is(err, webservice.ErrForbidden) {
		c.RespondJSON(403, map[string]any{"status": 0, "msg": "forbidden"})
		return
	}
	if errors.Is(err, cluster.ErrConflict) {
		c.RespondJSON(409, map[string]any{"status": 0, "msg": "configuration changed; reload before retrying", "error": "revision_conflict"})
		return
	}
	ajax(c, err.Error(), 0)
}

func respondClusterMutation(c Context, result webservice.MutationResult, err error) {
	partial := err != nil && (result.ConfigurationCommitted || len(result.CommandIDs) > 0)
	if err != nil && !partial {
		respondClusterMutationError(c, err)
		return
	}
	state, msg, status := "accepted", "operation accepted", 1
	if result.ConfigurationCommitted {
		state, msg = "committed", "configuration committed; check owner application status"
	}
	if len(result.CommandIDs) > 0 {
		state, msg = "queued", "runtime operations queued on owner nodes"
		if result.ConfigurationCommitted {
			msg = "configuration committed; runtime operations queued on owner nodes"
		}
	}
	if partial {
		state, status = "partial", 0
		msg = "some runtime operations queued; remaining operations could not be queued"
		if result.ConfigurationCommitted {
			msg = "configuration committed; requested runtime operation could not be queued; reload before retrying"
		}
	}
	ids := result.CommandIDs
	if ids == nil {
		ids = []int64{}
	}
	response := map[string]any{"status": status, "msg": msg, "state": state, "configuration_committed": result.ConfigurationCommitted, "revision": result.Revision, "command_ids": ids}
	if len(ids) > 0 {
		response["command_id"] = ids[0]
	}
	if partial {
		response["error"] = "command_queue_failed"
	}
	c.RespondJSON(200, response)
}

func (a *App) deleteClusterObject(c Context, kind string) bool {
	if !file.ClusterEnabled() {
		return false
	}
	expected := requestExpectedRevision(c)
	if expected < 0 {
		respondClusterMutationError(c, cluster.ErrConflict)
		return true
	}
	if err := webservice.DeleteClusterObject(kind, requestIntValue(c, "id"), expected); err != nil {
		respondClusterMutationError(c, err)
		return true
	}
	resource := map[string]string{"clients": "client", "tasks": "tunnel", "hosts": "host"}[kind]
	a.Emit(c, Event{Name: resource + ".deleted", Resource: resource, Action: "delete", Fields: map[string]interface{}{"id": requestIntValue(c, "id")}})
	ajax(c, "configuration deletion committed; check owner application status", 1)
	return true
}

func (a *App) controlClusterObject(c Context, kind, mode, action string) bool {
	if !file.ClusterEnabled() {
		return false
	}
	result, err := webservice.ControlClusterObject(kind, requestIntValue(c, "id"), requestExpectedRevision(c), mode, action)
	respondClusterMutation(c, result, err)
	return true
}

func resourceApplyState(node string, revision, applied int64, failure string) string {
	if node == "" {
		return ""
	}
	if failure != "" {
		return "failed"
	}
	if revision > applied {
		return "pending"
	}
	return "applied"
}
func respondQueuedCommand(c Context, id int64) {
	respondClusterMutation(c, webservice.MutationResult{CommandIDs: []int64{id}}, nil)
}
func (a *App) ClusterNodes(c Context) {
	if !file.ClusterEnabled() {
		c.RespondJSON(200, map[string]any{"enabled": false})
		return
	}
	nodes, err := server.ClusterNodeView()
	if err != nil {
		ajax(c, "cluster nodes unavailable", 0)
		return
	}
	c.RespondJSON(200, map[string]any{"enabled": true, "node": file.ClusterNode(), "nodes": nodes})
}
func (a *App) ClusterCommandStatus(c Context) {
	if !file.ClusterEnabled() {
		respondEmpty(c, 404)
		return
	}
	id, err := strconv.ParseInt(requestString(c, "command_id"), 10, 64)
	if err != nil || id <= 0 {
		respondEmpty(c, 400)
		return
	}
	cmd, err := file.ClusterBackendStore().GetCommand(id)
	if err != nil {
		respondEmpty(c, 404)
		return
	}
	authz := a.Services.Authz
	if authz == nil {
		authz = webservice.DefaultAuthorizationService{}
	}
	principal := PrincipalFromActor(c.Actor())
	permission := ""
	switch cmd.Kind {
	case "clients":
		permission = webservice.PermissionClientsRead
		err = authz.RequireClient(principal, cmd.ObjectID)
	case "tasks":
		permission = webservice.PermissionTunnelsRead
		err = authz.RequireTunnel(principal, cmd.ObjectID)
	case "hosts":
		permission = webservice.PermissionHostsRead
		err = authz.RequireHost(principal, cmd.ObjectID)
	default:
		permission = webservice.PermissionManagementAdmin
	}
	if err != nil || authz.RequirePermission(principal, permission) != nil {
		respondEmpty(c, 403)
		return
	}
	// Never return the payload: it may contain credentials or private configuration.
	c.RespondJSON(200, map[string]any{"status": 1, "command_id": cmd.ID, "node": cmd.Node, "kind": cmd.Kind, "object_id": cmd.ObjectID, "action": cmd.Action, "state": cmd.State, "error": cmd.Error, "updated": cmd.Updated})
}
func (a *App) DisconnectClusterClient(c Context) {
	if !file.ClusterEnabled() {
		ajax(c, "cluster storage is disabled", 0)
		return
	}
	id, err := webservice.QueueClientCommand(requestIntValue(c, "id"), requestString(c, "node"), "disconnect_client")
	if err != nil {
		ajax(c, "could not queue client disconnect", 0)
		return
	}
	respondQueuedCommand(c, id)
}
