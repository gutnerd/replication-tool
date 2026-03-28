package db

import (
	"context"
	"fmt"

	"replication-debugger/internal/connurl"

	"github.com/jackc/pgx/v5"
)

// DropReplicationSlot runs pg_drop_replication_slot on the primary.
// The slot must be inactive (no connected consumer). Requires sufficient privileges on the publisher.
func DropReplicationSlot(ctx context.Context, primaryJDBC, slotName string) error {
	pURL, err := connurl.PostgresFromJDBC(primaryJDBC)
	if err != nil {
		return err
	}
	conn, err := pgx.Connect(ctx, pURL)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)

	if _, err := conn.Exec(ctx, `SELECT pg_drop_replication_slot($1)`, slotName); err != nil {
		return fmt.Errorf("pg_drop_replication_slot(%q): %w", slotName, err)
	}
	return nil
}

// CreateLogicalReplicationSlot runs pg_create_logical_replication_slot on the primary with plugin pgoutput.
func CreateLogicalReplicationSlot(ctx context.Context, primaryJDBC, slotName string) error {
	pURL, err := connurl.PostgresFromJDBC(primaryJDBC)
	if err != nil {
		return err
	}
	conn, err := pgx.Connect(ctx, pURL)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)

	if _, err := conn.Exec(ctx, `SELECT pg_create_logical_replication_slot($1::name, 'pgoutput'::name)`, slotName); err != nil {
		return fmt.Errorf("pg_create_logical_replication_slot(%q, pgoutput): %w", slotName, err)
	}
	return nil
}
