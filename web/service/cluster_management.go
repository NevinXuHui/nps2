package service

import (
	"errors"
	"fmt"
	"strings"

	"github.com/djylb/nps/lib/cluster"
	"github.com/djylb/nps/lib/file"
)

func (b Backend) newResourceNode(requested string) (string, error) {
	if !b.ClusterEnabled() {
		return "", nil
	}
	node := strings.TrimSpace(requested)
	if node == "" {
		return b.ClusterNode(), nil
	}
	if node == b.ClusterNode() {
		return node, nil
	}
	nodes, err := b.ClusterBackendStore().Nodes()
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
func (b Backend) queueResourceCommand(node, action, kind string, id int) (int64, error) {
	return b.ClusterBackendStore().Enqueue(node, action, kind, id, []byte("{}"))
}
func (b Backend) clientCommandNode(client *file.Client, explicit string) string {
	if explicit != "" {
		return explicit
	}
	if client.IsConnect {
		return b.ClusterNode()
	}
	for _, node := range client.Nodes {
		if node.Node == b.ClusterNode() && node.Online {
			return node.Node
		}
	}
	if client.Node != "" {
		return client.Node
	}
	return b.ClusterNode()
}

// QueueClientCommand preserves resource authorization in the caller and validates an explicit node.
func (b Backend) QueueClientCommand(id int, node, action string) (int64, error) {
	client, err := b.Repository.GetClient(id)
	if err != nil {
		return 0, ErrClientNotFound
	}
	if id <= 0 {
		return 0, ErrVirtualClientOperation
	}
	if node != "" {
		if _, err = b.newResourceNode(node); err != nil {
			return 0, err
		}
		known := node == client.Node || node == b.ClusterNode() && client.IsConnect
		for _, status := range client.Nodes {
			if status.Node == node {
				known = true
			}
		}
		if !known {
			return 0, errors.New("client has no state on this node")
		}
	}
	return b.queueResourceCommand(b.clientCommandNode(client, node), action, "clients", id)
}

// checkClusterRevision binds changes to the version shown to the caller.
func (b Backend) checkClusterRevision(expected, current int64) error {
	if b.ClusterEnabled() && (expected < 0 || expected != current) {
		return cluster.ErrConflict
	}
	return nil
}

func (b Backend) DeleteClusterObject(kind string, id int, expected int64) error {
	if id <= 0 {
		return ErrVirtualClientOperation
	}
	return b.Store.JsonDb.ClusterDeleteExpected(kind, id, expected)
}

// ControlClusterObject commits a detached draft using the caller's version.
// The result preserves accepted commands even if a later enqueue fails.
func (b Backend) ControlClusterObject(kind string, id int, expected int64, mode, action string) (MutationResult, error) {
	repo := b.Repository
	mode = strings.TrimSpace(mode)
	switch kind {
	case "clients":
		client, err := repo.GetClient(id)
		if err != nil {
			return MutationResult{}, err
		}
		if err = b.checkClusterRevision(expected, client.Revision); err != nil {
			return MutationResult{}, err
		}
		if mode == "flow" {
			return (MutationResult{}).withCommand(b.QueueClientCommand(id, "", "reset_flow"))
		}
		if mode == "status" {
			client.Status = action == "start"
		} else {
			switch mode {
			case "flow_limit", "time_limit", "rate_limit", "conn_limit", "tunnel_limit":
				clearClientStatus(repo, client, mode)
			default:
				return MutationResult{}, ErrModeRequired
			}
		}
		if err = repo.SaveClient(client); err != nil {
			return MutationResult{}, err
		}
		result := committedMutation(client.Revision)
		if mode == "status" && !client.Status {
			return result.withCommand(b.QueueClientCommand(id, "", "disconnect_client"))
		}
		return result, nil
	case "tasks":
		tunnel, err := repo.GetTunnel(id)
		if err != nil {
			return MutationResult{}, err
		}
		if err = b.checkClusterRevision(expected, tunnel.Revision); err != nil {
			return MutationResult{}, err
		}
		if mode == "flow" {
			return (MutationResult{}).withCommand(b.queueResourceCommand(tunnel.Node, "reset_flow", kind, id))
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
		if err = b.checkClusterRevision(expected, host.Revision); err != nil {
			return MutationResult{}, err
		}
		if mode == "flow" {
			return (MutationResult{}).withCommand(b.queueResourceCommand(host.Node, "reset_flow", kind, id))
		}
		switch mode {
		case "":
			host.IsClose = action != "start"
		case "max_conn":
			host.SetMaxConn(0)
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
