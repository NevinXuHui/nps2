package server

import (
	"bufio"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"github.com/djylb/nps/lib/cluster"
	"github.com/djylb/nps/lib/file"
)

// Entries contain command identity and safe status only, never payload or executor errors.
type commandJournalEntry struct {
	ID                 int64
	Node, Action, Kind string
	ObjectID           int
	State, Error       string
}

func journalEntry(cmd cluster.Command) commandJournalEntry {
	return commandJournalEntry{ID: cmd.ID, Node: cmd.Node, Action: cmd.Action, Kind: cmd.Kind, ObjectID: cmd.ObjectID}
}

// executeClusterCommandOnce runs under ClusterWithLock. A durable intent precedes
// every side effect; an interrupted intent is uncertain and is never replayed.
// This trades automatic recovery for protection against repeated destructive operations.
func executeClusterCommandOnce(cmd cluster.Command) (string, error) {
	unavailable := errors.New("node command journal unavailable")
	path := filepath.Join(file.GetDb().JsonDb.RunPath, "conf", "cluster-commands-"+file.ClusterNode()+".jsonl")
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return "", unavailable
	}
	journal, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return "", unavailable
	}
	defer journal.Close()
	if info, err := journal.Stat(); err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
		return "", unavailable
	}
	wanted := journalEntry(cmd)
	var previous *commandJournalEntry
	scanner := bufio.NewScanner(journal)
	for scanner.Scan() {
		var entry commandJournalEntry
		if json.Unmarshal(scanner.Bytes(), &entry) != nil || entry.ID <= 0 || (entry.State != "inflight" && entry.State != "done") {
			return "", unavailable
		}
		if entry.ID == cmd.ID {
			if entry.Node != wanted.Node || entry.Action != wanted.Action || entry.Kind != wanted.Kind || entry.ObjectID != wanted.ObjectID {
				return "", unavailable
			}
			previous = &entry
		}
	}
	if scanner.Err() != nil {
		return "", unavailable
	}
	if previous != nil {
		if previous.State == "done" {
			return previous.Error, nil
		}
		return "node operation uncertain; submit a new command", nil
	}
	appendEntry := func(entry commandJournalEntry) error {
		data, err := json.Marshal(entry)
		if err != nil {
			return unavailable
		}
		data = append(data, '\n')
		if n, err := journal.Write(data); err != nil || n != len(data) {
			return unavailable
		}
		if journal.Sync() != nil {
			return unavailable
		}
		// Persist both the journal and a newly created conf directory entry.
		for _, directoryPath := range []string{filepath.Dir(path), filepath.Dir(filepath.Dir(path))} {
			directory, err := os.Open(directoryPath)
			if err != nil {
				return unavailable
			}
			err = directory.Sync()
			_ = directory.Close()
			if err != nil {
				return unavailable
			}
		}
		return nil
	}
	wanted.State = "inflight"
	if err := appendEntry(wanted); err != nil {
		return "", err
	}
	if err := executeClusterCommand(cmd); err != nil {
		wanted.Error = "node operation failed"
	}
	wanted.State = "done"
	if err := appendEntry(wanted); err != nil {
		return "", err
	}
	return wanted.Error, nil
}
