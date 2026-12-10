package cluster

import (
	"context"
	"database/sql"
)

// checkClientCredentials runs under the configuration revision lock. Older
// stores did not reserve RegisterKey, so reservations alone cannot protect them.
func checkClientCredentials(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, "SELECT object_id,node,data FROM nps_cluster_objects WHERE kind='clients' AND deleted=FALSE")
	if err != nil {
		return dbError(err)
	}
	defer rows.Close()
	seen := make(map[[32]byte]int)
	for rows.Next() {
		c := Change{Kind: "clients"}
		if err := rows.Scan(&c.ID, &c.Node, &c.Data); err != nil {
			return dbError(err)
		}
		v, err := validate(c)
		if err != nil {
			return err
		}
		for _, k := range v.keys {
			if k.kind != "clients.verifykey" {
				continue
			}
			if owner, ok := seen[k.hash]; ok && owner != c.ID {
				return ErrDuplicate
			}
			seen[k.hash] = c.ID
		}
	}
	return dbError(rows.Err())
}
