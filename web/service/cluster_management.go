package service

import (
	"errors"
	"fmt"
	"strings"

	"github.com/djylb/nps/lib/cluster"
	"github.com/djylb/nps/lib/file"
	"github.com/djylb/nps/server"
)

func newResourceNode(requested string) (string, error) {
	if !file.ClusterEnabled() {
		return "", nil
	}
	node := strings.TrimSpace(requested)
	if node == "" {
		return file.ClusterNode(), nil
	}
	if node == file.ClusterNode() {
		return node, nil
	}
	nodes, err := server.ClusterNodeView()
	if err != nil {
		return "", err
	}
	for _, n := range nodes {
		if n.ID == node {
			return node, nil
		}
	}
	return "", errors.New("unknown cluster node")
}
func queueResourceCommand(node, action, kind string, id int) (int64, error) {
	return server.ClusterCommand(node, action, kind, id)
}
func clientCommandNode(client *file.Client, explicit string) string {
	if explicit != "" {
		return explicit
	}
	if client.IsConnect {
		return file.ClusterNode()
	}
	for _, node := range client.Nodes {
		if node.Node == file.ClusterNode() && node.Online {
			return node.Node
		}
	}
	if client.Node != "" {
		return client.Node
	}
	return file.ClusterNode()
}

// QueueClientCommand preserves resource authorization in the caller and validates an explicit node.
func QueueClientCommand(id int, node, action string) (int64, error) {
	client, err := DefaultBackend().repo().GetClient(id)
	if err != nil {
		return 0, ErrClientNotFound
	}
	if id <= 0 {
		return 0, ErrVirtualClientOperation
	}
	if node != "" {
		if _, err = newResourceNode(node); err != nil {
			return 0, err
		}
		known := node == client.Node || node == file.ClusterNode() && client.IsConnect
		for _, status := range client.Nodes {
			if status.Node == node {
				known = true
			}
		}
		if !known {
			return 0, errors.New("client has no state on this node")
		}
	}
	return queueResourceCommand(clientCommandNode(client, node), action, "clients", id)
}

// checkClusterRevision binds changes to the version shown to the caller.
func checkClusterRevision(expected, current int64) error {
	if file.ClusterEnabled() && (expected < 0 || expected != current) {
		return cluster.ErrConflict
	}
	return nil
}

func DeleteClusterObject(kind string, id int, expected int64) error {
	if id <= 0 {
		return ErrVirtualClientOperation
	}
	return file.GetDb().JsonDb.ClusterDeleteExpected(kind, id, expected)
}

// ControlClusterObject commits a detached draft using the caller's version.
// The result preserves accepted commands even if a later enqueue fails.
func ControlClusterObject(kind string, id int, expected int64, mode, action string) (MutationResult, error) {
	repo := DefaultBackend().repo()
	mode = strings.TrimSpace(mode)
	switch kind {
	case "clients":
		client, err := repo.GetClient(id)
		if err != nil {
			return MutationResult{}, err
		}
		if err = checkClusterRevision(expected, client.Revision); err != nil {
			return MutationResult{}, err
		}
		if mode == "flow" {
			return (MutationResult{}).withCommand(QueueClientCommand(id, "", "reset_flow"))
		}
		if mode == "status" {
			client.Status = action == "start"
		} else {
			switch mode {
			case "flow_limit", "time_limit", "rate_limit", "conn_limit", "tunnel_limit":
				clearClientStatus(client, mode)
			default:
				return MutationResult{}, ErrModeRequired
			}
		}
		if err = repo.SaveClient(client); err != nil {
			return MutationResult{}, err
		}
		result := committedMutation(client.Revision)
		if mode == "status" && !client.Status {
			return result.withCommand(QueueClientCommand(id, "", "disconnect_client"))
		}
		return result, nil
	case "tasks":
		tunnel, err := repo.GetTunnel(id)
		if err != nil {
			return MutationResult{}, err
		}
		if err = checkClusterRevision(expected, tunnel.Revision); err != nil {
			return MutationResult{}, err
		}
		if mode == "flow" {
			return (MutationResult{}).withCommand(queueResourceCommand(tunnel.Node, "reset_flow", kind, id))
		}
		switch mode {
		case "":
			tunnel.Status = action == "start"
		case "max_conn":
			tunnel.SetMaxConn(0)
		case "upload_limit":
			tunnel.ClearUploadLimit()
		case "download_limit":
			tunnel.ClearDownloadLimit()
		default:
			if err = applyTunnelStatus(tunnel, mode, action); err != nil {
				return MutationResult{}, err
			}
		}
		if err = repo.SaveTunnel(tunnel); err != nil {
			return MutationResult{}, err
		}
		return committedMutation(tunnel.Revision), nil
	case "hosts":
		host, err := repo.GetHost(id)
		if err != nil {
			return MutationResult{}, err
		}
		if err = checkClusterRevision(expected, host.Revision); err != nil {
			return MutationResult{}, err
		}
		if mode == "flow" {
			return (MutationResult{}).withCommand(queueResourceCommand(host.Node, "reset_flow", kind, id))
		}
		switch mode {
		case "":
			host.IsClose = action != "start"
		case "upload_limit":
			host.ClearUploadLimit()
		case "download_limit":
			host.ClearDownloadLimit()
		default:
			if err = applyHostStatus(host, mode, action); err != nil {
				return MutationResult{}, err
			}
		}
		if err = repo.SaveHost(host, ""); err != nil {
			return MutationResult{}, err
		}
		return committedMutation(host.Revision), nil
	}
	return MutationResult{}, fmt.Errorf("unsupported cluster resource %q", kind)
}
