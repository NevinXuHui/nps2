package main

import (
	"fmt"
	"strings"

	"github.com/djylb/nps/lib/accesslog"
	"github.com/djylb/nps/lib/cluster"
	"github.com/djylb/nps/lib/file"
	"github.com/djylb/nps/lib/runenv"
	"github.com/djylb/nps/lib/servercfg"
	"github.com/djylb/nps/lib/storage"
)

func openMySQL(cfg *servercfg.Snapshot) (*storage.MySQL, error) {
	settings, err := storage.Resolve(runenv.GetRunPath(), storage.Settings{Driver: cfg.Storage.Driver, DSN: cfg.Storage.DSN}, cfg.Storage.DSNEnv)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(settings.DSN) == "" {
		return nil, fmt.Errorf("mysql DSN is missing; configure the database connection")
	}
	return storage.Open(settings.DSN)
}

func initPersistence(store *file.DbUtils, cfg *servercfg.Snapshot) (func(), error) {
	node, err := currentClusterNode()
	if err != nil {
		return nil, err
	}
	settings, err := storage.Resolve(runenv.GetRunPath(), storage.Settings{Driver: cfg.Storage.Driver, DSN: cfg.Storage.DSN}, cfg.Storage.DSNEnv)
	if err != nil {
		return nil, err
	}
	if err := validateClusterSettings(settings, node); err != nil {
		return nil, err
	}
	var db *storage.MySQL
	var shared *cluster.Store
	if node != "" {
		shared, err = cluster.Open(settings.DSN, node)
		if err != nil {
			return nil, err
		}
		if err = store.JsonDb.ConfigureCluster(shared, node); err != nil {
			shared.DB.Close()
			return nil, err
		}
		if err = store.Load(); err != nil {
			shared.DB.Close()
			return nil, err
		}
		if err = store.JsonDb.ClusterRestoreRuntime(); err != nil {
			shared.DB.Close()
			return nil, err
		}
	} else {
		switch settings.Driver {
		case "file":
		case "mysql":
			var err error
			db, err = openMySQL(cfg)
			if err != nil {
				return nil, err
			}
			for _, kind := range []string{"clients", "tasks", "hosts", "global"} {
				if _, err := db.Load(kind); err != nil {
					db.DB.Close()
					return nil, fmt.Errorf("read mysql %s: %w", kind, err)
				}
			}
			store.JsonDb.SetPersistence(db)
		default:
			return nil, fmt.Errorf("unsupported storage_driver %q", settings.Driver)
		}
	}
	if shared == nil {
		if err = store.Load(); err != nil {
			if db != nil {
				db.DB.Close()
			}
			return nil, err
		}
	}
	var recorder *accesslog.Store
	if cfg.AccessLog.Enabled {
		var err error
		if db != nil {
			recorder, err = accesslog.Open(runenv.GetRunPath(), db.DB, cfg.AccessLog.RetentionDays)
		} else {
			recorder, err = accesslog.Open(runenv.GetRunPath(), nil, cfg.AccessLog.RetentionDays)
		}
		if err != nil {
			if db != nil {
				db.DB.Close()
			}
			if shared != nil {
				shared.DB.Close()
			}
			return nil, fmt.Errorf("initialize access logs: %w", err)
		}
		accesslog.SetDefault(recorder)
	}
	storage.SetActive(settings)
	return func() {
		if recorder != nil {
			accesslog.SetDefault(nil)
			_ = recorder.Close()
		}
		if db != nil {
			_ = db.DB.Close()
		}
		if shared != nil {
			_ = shared.DB.Close()
		}
	}, nil
}

func migrateMySQL(cfg *servercfg.Snapshot) error {
	if node, err := currentClusterNode(); err != nil {
		return err
	} else if node != "" {
		return fmt.Errorf("legacy migration is disabled in cluster mode; use nps-cluster-import")
	}
	data, err := file.ReadImport(runenv.GetRunPath())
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
