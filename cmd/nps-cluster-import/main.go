// nps-cluster-import validates two final snapshots before importing cluster configuration.
// DSNs are accepted only through named environment variables and never printed.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/djylb/nps/lib/cluster"
	"github.com/go-sql-driver/mysql"
)

type options struct {
	LegacyDSNEnv, TargetDSNEnv, LegacyNode, JSONNode, JSONRoot, Manifest string
	Preflight, Apply, RestoreRuntime                                     bool
}

type manifest struct {
	Version             int                       `json:"version"`
	Status              string                    `json:"status"`
	ConfigurationSHA256 string                    `json:"configuration_sha256"`
	RuntimeSHA256       string                    `json:"runtime_baseline_sha256"`
	Counts              map[string]int            `json:"counts"`
	NodeCounts          map[string]map[string]int `json:"node_counts"`
	SkippedVirtual      int                       `json:"skipped_virtual_clients"`
	BaselineComplete    bool                      `json:"runtime_baseline_complete"`
	Updated             time.Time                 `json:"updated_at"`
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "cluster import failed:", err)
		os.Exit(1)
	}
}

func parseOptions(args []string) (options, error) {
	var o options
	f := flag.NewFlagSet("nps-cluster-import", flag.ContinueOnError)
	f.SetOutput(io.Discard)
	f.StringVar(&o.LegacyDSNEnv, "legacy-dsn-env", "NPS_LEGACY_DSN", "environment variable containing the old MySQL DSN")
	f.StringVar(&o.TargetDSNEnv, "target-dsn-env", "NPS_CLUSTER_DSN", "environment variable containing the cluster DSN")
	f.StringVar(&o.LegacyNode, "legacy-node", "node152", "owner of the legacy MySQL snapshot")
	f.StringVar(&o.JSONNode, "json-node", "node118", "owner of the final file snapshot")
	f.StringVar(&o.JSONRoot, "json-root", "", "final file snapshot root containing conf/*.json")
	f.StringVar(&o.Manifest, "manifest", "", "protected manifest path, required for writes or recovery")
	f.BoolVar(&o.Preflight, "preflight", false, "read-only validation; also the default")
	f.BoolVar(&o.Apply, "apply", false, "import configuration and runtime baseline; both NPS writers must be stopped")
	f.BoolVar(&o.RestoreRuntime, "restore-runtime-only", false, "explicit recovery of an incomplete baseline; verifies exact imported configuration")
	if err := f.Parse(args); err != nil || len(f.Args()) != 0 {
		return o, errors.New("invalid command arguments; use --json-root and named DSN environment variables")
	}
	modes := 0
	for _, enabled := range []bool{o.Preflight, o.Apply, o.RestoreRuntime} {
		if enabled {
			modes++
		}
	}
	if modes > 1 {
		return o, errors.New("choose one import mode")
	}
	if o.JSONRoot == "" || !nodePattern.MatchString(o.LegacyNode) || !nodePattern.MatchString(o.JSONNode) || o.LegacyNode == o.JSONNode {
		return o, errors.New("a JSON root and two distinct valid node identifiers are required")
	}
	if (o.Apply || o.RestoreRuntime) && o.Manifest == "" {
		return o, errors.New("write modes require a manifest path")
	}
	return o, nil
}

func readLegacy(dsn, node string) (sourceData, error) {
	source := sourceData{Node: node, Data: map[string][]byte{}}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || cfg.DBName == "" {
		return source, errors.New("invalid legacy database configuration")
	}
	cfg.ParseTime = true
	cfg.Timeout = 5 * time.Second
	cfg.ReadTimeout = 15 * time.Second
	cfg.WriteTimeout = 15 * time.Second
	cfg.MultiStatements = false
	db, err := sql.Open("mysql", cfg.FormatDSN())
	if err != nil {
		return source, errors.New("cannot open legacy database")
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return source, errors.New("cannot begin read-only legacy snapshot")
	}
	defer tx.Rollback()
	for _, kind := range kinds {
		rows, err := tx.QueryContext(ctx, "SELECT payload FROM nps_objects WHERE kind=? ORDER BY object_id", kind)
		if err != nil {
			return source, fmt.Errorf("cannot read legacy %s snapshot", kind)
		}
		items := []json.RawMessage{}
		for rows.Next() {
			var raw json.RawMessage
			if rows.Scan(&raw) != nil {
				rows.Close()
				return source, errors.New("cannot read legacy object")
			}
			items = append(items, raw)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return source, errors.New("cannot complete legacy snapshot")
		}
		if kind == "global" {
			if len(items) != 1 {
				return source, errors.New("legacy snapshot must contain one global object")
			}
			source.Data[kind] = items[0]
		} else {
			encoded, err := json.Marshal(items)
			if err != nil {
				return source, fmt.Errorf("invalid legacy %s JSON", kind)
			}
			source.Data[kind] = encoded
		}
	}
	if tx.Commit() != nil {
		return source, errors.New("cannot complete read-only legacy snapshot")
	}
	return source, nil
}

func readJSON(root, node string) (sourceData, error) {
	source := sourceData{Node: node, Data: map[string][]byte{}}
	for _, kind := range kinds {
		data, err := os.ReadFile(filepath.Join(root, "conf", kind+".json"))
		if err != nil {
			return source, fmt.Errorf("cannot read final %s JSON file", kind)
		}
		source.Data[kind] = data
	}
	return source, nil
}

func writeManifest(path string, m manifest) error {
	m.Updated = time.Now().UTC()
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return errors.New("cannot encode import manifest")
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".nps-cluster-manifest-*")
	if err != nil {
		return errors.New("cannot create protected import manifest")
	}
	temporary := f.Name()
	// A failed write leaves its protected temporary file for diagnosis rather than deleting artifacts.
	if err = f.Chmod(0600); err == nil {
		_, err = f.Write(append(data, '\n'))
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return errors.New("cannot persist import manifest")
	}
	if os.Rename(temporary, path) != nil {
		return errors.New("cannot activate import manifest")
	}
	directory, err := os.Open(filepath.Dir(path))
	if err != nil {
		return errors.New("cannot persist import manifest directory")
	}
	defer directory.Close()
	if directory.Sync() != nil {
		return errors.New("cannot persist import manifest directory")
	}
	return nil
}

func readManifest(path string) (manifest, error) {
	var m manifest
	data, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(data, &m) != nil || m.Version != 2 || !validDigest(m.ConfigurationSHA256) || !validDigest(m.RuntimeSHA256) {
		return m, errors.New("cannot read valid import recovery manifest")
	}
	return m, nil
}

func validDigest(value string) bool {
	if len(value) != 64 {
		return false
	}
	for _, c := range value {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func ensureNoLiveNodes(store *cluster.Store) error {
	nodes, err := store.Nodes()
	if err != nil {
		return err
	}
	for _, node := range nodes {
		if time.Since(node.Seen) < time.Minute {
			return errors.New("cluster nodes are active; stop both NPS writers before importing runtime")
		}
	}
	return nil
}

func importedConfiguration(store *cluster.Store, nodes []string) ([]cluster.Record, error) {
	all := []cluster.Record{}
	seen := map[string]bool{}
	for _, node := range nodes {
		scoped := *store
		scoped.Node = node
		snapshot, err := scoped.Snapshot()
		if err != nil {
			return nil, err
		}
		for _, r := range snapshot.Records {
			key := fmt.Sprintf("%s:%d", r.Kind, r.ID)
			if r.Kind == "global" {
				key += ":" + r.Node
			}
			if !seen[key] {
				all = append(all, r)
				seen[key] = true
			}
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var total int
	if err := store.DB.QueryRowContext(ctx, "SELECT COUNT(*) FROM nps_cluster_objects").Scan(&total); err != nil {
		return nil, errors.New("cannot verify complete imported configuration")
	}
	if total != len(all) {
		return nil, errors.New("unexpected additional or deleted imported configuration")
	}
	return all, nil
}

func run(args []string, out io.Writer) error {
	o, err := parseOptions(args)
	if err != nil {
		return err
	}
	legacyDSN := os.Getenv(o.LegacyDSNEnv)
	if legacyDSN == "" {
		return errors.New("legacy DSN environment variable is missing")
	}
	legacy, err := readLegacy(legacyDSN, o.LegacyNode)
	if err != nil {
		return err
	}
	files, err := readJSON(o.JSONRoot, o.JSONNode)
	if err != nil {
		return err
	}
	batch, err := buildImport([]sourceData{legacy, files})
	if err != nil {
		return err
	}
	digest, err := configurationDigest(batch.Records)
	if err != nil {
		return err
	}
	baselineDigest, err := runtimeDigest(batch.Runtime)
	if err != nil {
		return err
	}
	m := manifest{Version: 2, Status: "preflight", ConfigurationSHA256: digest, RuntimeSHA256: baselineDigest, Counts: batch.Counts, NodeCounts: batch.NodeCounts, SkippedVirtual: batch.SkippedVirtual}
	if !o.Apply && !o.RestoreRuntime {
		return json.NewEncoder(out).Encode(m)
	}
	targetDSN := os.Getenv(o.TargetDSNEnv)
	if targetDSN == "" {
		return errors.New("target DSN environment variable is missing")
	}
	if o.RestoreRuntime {
		previous, err := readManifest(o.Manifest)
		if err != nil {
			return err
		}
		if previous.ConfigurationSHA256 != digest || previous.RuntimeSHA256 != baselineDigest || previous.BaselineComplete ||
			(previous.Status != "prepared" && previous.Status != "configuration_imported") {
			return errors.New("recovery manifest does not match an incomplete import")
		}
	} else {
		if _, err := os.Stat(o.Manifest); err == nil || !os.IsNotExist(err) {
			return errors.New("refusing to overwrite an existing import manifest; use explicit runtime recovery")
		}
		m.Status = "prepared"
		if err := writeManifest(o.Manifest, m); err != nil {
			return err
		}
	}
	store, err := cluster.Open(targetDSN, o.LegacyNode)
	if err != nil {
		return err
	}
	defer store.DB.Close()
	if err := ensureNoLiveNodes(store); err != nil {
		return err
	}
	nodes := []string{o.LegacyNode, o.JSONNode}
	sort.Strings(nodes)
	if o.RestoreRuntime {
		actual, err := importedConfiguration(store, nodes)
		if err != nil {
			return err
		}
		if !sameConfiguration(batch.Records, actual) {
			return errors.New("imported configuration differs; refusing runtime recovery")
		}
	} else if err := store.Import(batch.Records); err != nil {
		return err
	}
	m.Status = "configuration_imported"
	if err := writeManifest(o.Manifest, m); err != nil {
		return errors.New("configuration imported but manifest update failed; do not start NPS")
	}
	for _, node := range nodes {
		scoped := *store
		scoped.Node = node
		if err := scoped.PutRuntimes(batch.Runtime[node]); err != nil {
			return errors.New("runtime baseline incomplete; do not start NPS; use explicit runtime recovery")
		}
	}
	m.Status = "complete"
	m.BaselineComplete = true
	if err := writeManifest(o.Manifest, m); err != nil {
		return errors.New("baseline written but completion manifest unavailable; do not start NPS")
	}
	return json.NewEncoder(out).Encode(m)
}
