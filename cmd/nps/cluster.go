package main

import (
	"errors"
	"os"
	"strings"

	"github.com/djylb/nps/lib/servercfg"
	"github.com/djylb/nps/lib/storage"
)

func resolveClusterNode(configured, environment string) (string, error) {
	node := strings.TrimSpace(configured)
	if strings.TrimSpace(environment) != "" {
		node = strings.TrimSpace(environment)
	}
	if len(node) > 64 {
		return "", errors.New("invalid cluster node identifier")
	}
	for _, c := range node {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == '.') {
			return "", errors.New("invalid cluster node identifier")
		}
	}
	return node, nil
}

func currentClusterNode() (string, error) {
	return resolveClusterNode(servercfg.String("cluster_node"), os.Getenv("NPS_CLUSTER_NODE"))
}

func loadOfficialUpdateConfig(load func() error) error {
	if err := load(); err != nil {
		return errors.New("cannot confirm server mode from configuration; refusing official binary update")
	}
	if node, err := currentClusterNode(); err != nil || node != "" {
		return errors.New("official binary updates are disabled in cluster mode; deploy a verified cluster build")
	}
	return nil
}

func validateClusterSettings(settings storage.Settings, node string) error {
	if node == "" {
		return nil
	}
	if settings.Driver != "mysql" {
		return errors.New("cluster mode requires storage_driver=mysql")
	}
	if strings.TrimSpace(settings.DSN) == "" {
		return errors.New("cluster database connection is missing")
	}
	return nil
}
