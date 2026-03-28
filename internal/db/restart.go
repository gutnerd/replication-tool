package db

import (
	"context"
	"fmt"
	"strings"

	"replication-debugger/internal/connurl"

	"github.com/jackc/pgx/v5"
)

// RestartSubscription runs ALTER SUBSCRIPTION … DISABLE then ENABLE on the subscriber.
// That stops and restarts the logical replication apply worker for the subscription.
func RestartSubscription(ctx context.Context, subscriberJDBC, subname string) error {
	sURL, err := connurl.PostgresFromJDBC(subscriberJDBC)
	if err != nil {
		return err
	}
	conn, err := pgx.Connect(ctx, sURL)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)

	id := pgx.Identifier{subname}
	q := id.Sanitize()
	if _, err := conn.Exec(ctx, fmt.Sprintf("ALTER SUBSCRIPTION %s DISABLE", q)); err != nil {
		return fmt.Errorf("disable subscription %q: %w", subname, err)
	}
	if _, err := conn.Exec(ctx, fmt.Sprintf("ALTER SUBSCRIPTION %s ENABLE", q)); err != nil {
		return fmt.Errorf("enable subscription %q: %w", subname, err)
	}
	return nil
}

// DisableSubscription runs ALTER SUBSCRIPTION … DISABLE on the subscriber (replication stops until ENABLE).
func DisableSubscription(ctx context.Context, subscriberJDBC, subname string) error {
	sURL, err := connurl.PostgresFromJDBC(subscriberJDBC)
	if err != nil {
		return err
	}
	conn, err := pgx.Connect(ctx, sURL)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)

	id := pgx.Identifier{subname}
	q := id.Sanitize()
	if _, err := conn.Exec(ctx, fmt.Sprintf("ALTER SUBSCRIPTION %s DISABLE", q)); err != nil {
		return fmt.Errorf("disable subscription %q: %w", subname, err)
	}
	return nil
}

// SetSubscriptionSlotNone runs ALTER SUBSCRIPTION … SET (slot_name = NONE) on the subscriber.
// The subscription must be disabled. The subscriber stops using the publisher’s logical slot.
func SetSubscriptionSlotNone(ctx context.Context, subscriberJDBC, subname string) error {
	sURL, err := connurl.PostgresFromJDBC(subscriberJDBC)
	if err != nil {
		return err
	}
	conn, err := pgx.Connect(ctx, sURL)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)

	id := pgx.Identifier{subname}
	q := id.Sanitize()
	if _, err := conn.Exec(ctx, fmt.Sprintf("ALTER SUBSCRIPTION %s SET (slot_name = NONE)", q)); err != nil {
		return fmt.Errorf("set slot_name = NONE for subscription %q: %w", subname, err)
	}
	return nil
}

// SetSubscriptionSlotName runs ALTER SUBSCRIPTION … SET (slot_name = '…') on the subscriber.
// The subscription must be disabled. slotName must be a valid replication slot name on the publisher.
func SetSubscriptionSlotName(ctx context.Context, subscriberJDBC, subname, slotName string) error {
	sURL, err := connurl.PostgresFromJDBC(subscriberJDBC)
	if err != nil {
		return err
	}
	conn, err := pgx.Connect(ctx, sURL)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)

	id := pgx.Identifier{subname}
	q := id.Sanitize()
	// Bind parameters ($1) are not accepted in this SET clause; the server parses $1 as invalid SQL.
	lit := "'" + strings.ReplaceAll(slotName, "'", "''") + "'"
	if _, err := conn.Exec(ctx, fmt.Sprintf("ALTER SUBSCRIPTION %s SET (slot_name = %s)", q, lit)); err != nil {
		return fmt.Errorf("set slot_name for subscription %q: %w", subname, err)
	}
	return nil
}

// RefreshPublication runs ALTER SUBSCRIPTION … REFRESH PUBLICATION on the subscriber.
// It picks up tables newly added to the publication on the publisher (see PostgreSQL docs).
func RefreshPublication(ctx context.Context, subscriberJDBC, subname string) error {
	sURL, err := connurl.PostgresFromJDBC(subscriberJDBC)
	if err != nil {
		return err
	}
	conn, err := pgx.Connect(ctx, sURL)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)

	id := pgx.Identifier{subname}
	q := id.Sanitize()
	if _, err := conn.Exec(ctx, fmt.Sprintf("ALTER SUBSCRIPTION %s REFRESH PUBLICATION", q)); err != nil {
		return fmt.Errorf("refresh publication for subscription %q: %w", subname, err)
	}
	return nil
}
