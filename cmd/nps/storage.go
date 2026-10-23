package main

import (
	"fmt"
	"strings"

	"github.com/djylb/nps/lib/accesslog"
	"github.com/djylb/nps/lib/common"
	"github.com/djylb/nps/lib/file"
	"github.com/djylb/nps/lib/servercfg"
	"github.com/djylb/nps/lib/storage"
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
	settings, err := storage.Resolve(common.GetRunPath(), storage.Settings{Driver: cfg.Storage.Driver, DSN: cfg.Storage.DSN}, cfg.Storage.DSNEnv)
	if err != nil {
		return err
	}
	var db *storage.MySQL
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
			return fmt.Errorf("initialize access logs: %w", err)
		}
		accesslog.SetDefault(recorder)
	}
	storage.SetActive(settings)
	return nil
}

func migrateMySQL(cfg *servercfg.Snapshot) error {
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
