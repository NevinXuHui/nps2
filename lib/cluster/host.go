package cluster

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

// checkHostRoutes runs under the configuration revision lock after all batch
// changes are applied, so swaps and add-before-delete replacements remain valid.
func checkHostRoutes(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, "SELECT node,data FROM nps_cluster_objects WHERE kind='hosts' AND deleted=FALSE")
	if err != nil {
		return dbError(err)
	}
	defer rows.Close()
	type routeKey struct{ node, host, location string }
	seen := map[routeKey]uint8{}
	for rows.Next() {
		var node string
		var data []byte
		if err := rows.Scan(&node, &data); err != nil {
			return dbError(err)
		}
		var host struct{ Host, Location, Scheme string }
		if json.Unmarshal(data, &host) != nil {
			return errors.New("cluster: invalid host routing configuration")
		}
		// The storage layer also accepts partial objects. An empty Host does not
		// define a route and is validated by the management layer when enabled.
		if host.Host == "" {
			continue
		}
		if host.Location == "" {
			host.Location = "/"
		}
		var mask uint8
		switch host.Scheme {
		case "http":
			mask = 1
		case "https":
			mask = 2
		default:
			mask = 3
		}
		key := routeKey{node, host.Host, host.Location}
		if seen[key]&mask != 0 {
			return ErrDuplicate
		}
		seen[key] |= mask
	}
	return dbError(rows.Err())
}
