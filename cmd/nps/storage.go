package main

import (
	"fmt"
	"strings"

	"github.com/djylb/nps/lib/accesslog"
	"github.com/djylb/nps/lib/cluster"
	"github.com/djylb/nps/lib/common"
	"github.com/djylb/nps/lib/file"
	"github.com/djylb/nps/lib/servercfg"
	"github.com/djylb/nps/lib/storage"
	"github.com/djylb/nps/server"
)

func openMySQL(cfg *servercfg.Snapshot) (*storage.MySQL, error) {
	settings, err := storage.Resolve(common.GetRunPath(), storage.Settings{Driver: cfg.Storage.Driver, DSN: cfg.Storage.DSN}, cfg.Storage.DSNEnv)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(settings.DSN) == "" {
		return nil, fmt.Errorf("mysql DSN is missing; configure the database connection")
	}
	return storage.Open(settings.DSN)
}

func initPersistence(cfg *servercfg.Snapshot) error {
	node, err := currentClusterNode()
	if err != nil {
		return err
	}
	settings, err := storage.Resolve(common.GetRunPath(), storage.Settings{Driver: cfg.Storage.Driver, DSN: cfg.Storage.DSN}, cfg.Storage.DSNEnv)
	if err != nil {
		return err
	}
	if err := validateClusterSettings(settings, node); err != nil {
		return err
	}
	var db *storage.MySQL
	var shared *cluster.Store
	if node != "" {
		server.DisableRemoteUpdate = true
		shared, err = cluster.Open(settings.DSN, node)
		if err != nil {
			return err
		}
		if err = file.ConfigureCluster(shared, node); err != nil {
			shared.DB.Close()
			return err
		}
		file.GetDb()
		if err = file.ClusterRestoreRuntime(); err != nil {
			shared.DB.Close()
			return err
		}
	} else {
		switch settings.Driver {
		case "file":
		case "mysql":
			var err error
			db, err = openMySQL(cfg)
			if err != nil {
				return err
			}
			for _, kind := range []string{"clients", "tasks", "hosts", "global"} {
				if _, err := db.Load(kind); err != nil {
					db.DB.Close()
					return fmt.Errorf("read mysql %s: %w", kind, err)
				}
			}
			file.SetPersistence(db)
		default:
			return fmt.Errorf("unsupported storage_driver %q", settings.Driver)
		}
	}
	if cfg.AccessLog.Enabled {
		var recorder *accesslog.Store
		var err error
		if db != nil {
			recorder, err = accesslog.Open(common.GetRunPath(), db.DB, cfg.AccessLog.RetentionDays)
		} else {
			recorder, err = accesslog.Open(common.GetRunPath(), nil, cfg.AccessLog.RetentionDays)
		}
		if err != nil {
			if db != nil {
				db.DB.Close()
			}
			if shared != nil {
				shared.DB.Close()
			}
			return fmt.Errorf("initialize access logs: %w", err)
		}
		accesslog.SetDefault(recorder)
	}
	storage.SetActive(settings)
	return nil
}

func migrateMySQL(cfg *servercfg.Snapshot) error {
	if node, err := currentClusterNode(); err != nil {
		return err
	} else if node != "" {
		return fmt.Errorf("legacy migration is disabled in cluster mode; use nps-cluster-import")
	}
	data, err := file.ReadImport(common.GetRunPath())
	if err != nil {
		return err
	}
	db, err := openMySQL(cfg)
	if err != nil {
		return err
	}
	defer db.DB.Close()
	return db.Import(data)
}
