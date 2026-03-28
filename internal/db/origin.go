package db

import (
	"context"
	"fmt"

	"replication-debugger/internal/connurl"

	"github.com/jackc/pgx/v5"
)

// AdvanceReplicationOrigin runs pg_replication_origin_advance(origin_name, lsn) on the subscriber.
// Typically used while the subscription is disabled; requires appropriate privileges.
func AdvanceReplicationOrigin(ctx context.Context, subscriberJDBC, originName, lsn string) error {
	sURL, err := connurl.PostgresFromJDBC(subscriberJDBC)
	if err != nil {
		return err
	}
	conn, err := pgx.Connect(ctx, sURL)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)

	if _, err := conn.Exec(ctx, `SELECT pg_replication_origin_advance($1, $2::pg_lsn)`, originName, lsn); err != nil {
		return fmt.Errorf("pg_replication_origin_advance(%q, %q): %w", originName, lsn, err)
	}
	return nil
}
