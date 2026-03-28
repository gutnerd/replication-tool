package db

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"replication-debugger/internal/config"
	"replication-debugger/internal/connurl"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

type LagRow struct {
	Environment           string
	SubscriptionName      string
	PrimaryReplicationLag *int64
	SubscriberApplyLag    *int64
	PrimarySlotHint       string
}

type TableData struct {
	Columns []string
	Rows    [][]string
}

type SubscriptionDetail struct {
	Title                 string
	SubscriberLines       []string
	PublisherLines        []string
	SubEnabled            bool   // from pg_subscription.subenabled; false if catalog row missing
	ReplicationOriginName string // subscriber origin name, typically pg_<subscription_oid>
	PrimarySlotName       string // logical slot name on publisher (subslotname or subname)
}

func int8Ptr(n pgtype.Int8) *int64 {
	if !n.Valid {
		return nil
	}
	v := n.Int64
	return &v
}

func cellString(v any) string {
	if v == nil {
		return ""
	}
	return fmt.Sprint(v)
}

func FetchLagRows(ctx context.Context, envName, primaryJDBC, subscriberJDBC string) ([]LagRow, error) {
	pURL, err := connurl.PostgresFromJDBC(primaryJDBC)
	if err != nil {
		return nil, err
	}
	sURL, err := connurl.PostgresFromJDBC(subscriberJDBC)
	if err != nil {
		return nil, err
	}

	connP, err := pgx.Connect(ctx, pURL)
	if err != nil {
		return nil, err
	}
	defer connP.Close(ctx)

	connS, err := pgx.Connect(ctx, sURL)
	if err != nil {
		return nil, err
	}
	defer connS.Close(ctx)

	type slotInfo struct {
		lag   *int64
		cfln  string
		cwals string
	}
	primarySlots := map[string]slotInfo{}

	rowsP, err := connP.Query(ctx, `
SELECT
  slot_name::text,
  pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint AS replication_lag_bytes,
  confirmed_flush_lsn::text,
  pg_current_wal_lsn()::text
FROM pg_replication_slots
WHERE slot_type = 'logical'
ORDER BY slot_name`)
	if err != nil {
		return nil, err
	}
	defer rowsP.Close()

	for rowsP.Next() {
		var name, cfl, cwl string
		var lag pgtype.Int8
		if err := rowsP.Scan(&name, &lag, &cfl, &cwl); err != nil {
			return nil, err
		}
		primarySlots[name] = slotInfo{lag: int8Ptr(lag), cfln: cfl, cwals: cwl}
	}

	type subRow struct {
		name string
		lag  *int64
	}
	var subs []subRow
	rowsS, err := connS.Query(ctx, `
SELECT
  subname::text,
  pg_wal_lsn_diff(latest_end_lsn, received_lsn)::bigint AS apply_lag_bytes
FROM pg_stat_subscription
ORDER BY subname`)
	if err != nil {
		return nil, err
	}
	defer rowsS.Close()

	for rowsS.Next() {
		var name string
		var lag pgtype.Int8
		if err := rowsS.Scan(&name, &lag); err != nil {
			return nil, err
		}
		subs = append(subs, subRow{name: name, lag: int8Ptr(lag)})
	}

	nameSet := map[string]struct{}{}
	var names []string
	for _, s := range subs {
		if _, ok := nameSet[s.name]; !ok {
			nameSet[s.name] = struct{}{}
			names = append(names, s.name)
		}
	}
	for n := range primarySlots {
		if _, ok := nameSet[n]; !ok {
			names = append(names, n)
			nameSet[n] = struct{}{}
		}
	}
	sort.Strings(names)

	subBy := map[string]subRow{}
	for _, s := range subs {
		subBy[s.name] = s
	}

	var out []LagRow
	for _, name := range names {
		slot := primarySlots[name]
		sub := subBy[name]
		var hint string
		if slot.cfln != "" || slot.cwals != "" {
			hint = slot.cfln + " → " + slot.cwals
		}
		out = append(out, LagRow{
			Environment:           envName,
			SubscriptionName:      name,
			PrimaryReplicationLag: slot.lag,
			SubscriberApplyLag:    sub.lag,
			PrimarySlotHint:       hint,
		})
	}
	return out, nil
}

func FetchAllLag(ctx context.Context, envs []config.Environment) ([]LagRow, error) {
	var all []LagRow
	for _, e := range envs {
		rows, err := FetchLagRows(ctx, e.Name, e.Primary, e.Subscriber)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", e.Name, err)
		}
		all = append(all, rows...)
	}
	return all, nil
}

func FetchPgStatSubscription(ctx context.Context, subscriberJDBC string) (TableData, error) {
	sURL, err := connurl.PostgresFromJDBC(subscriberJDBC)
	if err != nil {
		return TableData{}, err
	}
	conn, err := pgx.Connect(ctx, sURL)
	if err != nil {
		return TableData{}, err
	}
	defer conn.Close(ctx)

	rows, err := conn.Query(ctx, `
SELECT
  COALESCE(subid::text, '') AS subid,
  COALESCE(subname::text, '') AS subname,
  COALESCE(pid::text, '') AS pid,
  COALESCE(leader_pid::text, '') AS leader_pid,
  COALESCE(
    CASE
      WHEN relid IS NULL THEN ''
      WHEN relid = 0 THEN '0'
      ELSE relid::regclass::text
    END, '') AS relid,
  COALESCE(received_lsn::text, '') AS received_lsn,
  COALESCE(last_msg_send_time::text, '') AS last_msg_send_time,
  COALESCE(last_msg_receipt_time::text, '') AS last_msg_receipt_time,
  COALESCE(latest_end_lsn::text, '') AS latest_end_lsn,
  COALESCE(latest_end_time::text, '') AS latest_end_time
FROM pg_stat_subscription
ORDER BY subname`)
	if err != nil {
		return TableData{}, err
	}
	defer rows.Close()

	fd := rows.FieldDescriptions()
	cols := make([]string, len(fd))
	for i := range fd {
		cols[i] = string(fd[i].Name)
	}
	var out [][]string
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return TableData{}, err
		}
		line := make([]string, len(vals))
		for i := range vals {
			line[i] = cellString(vals[i])
		}
		out = append(out, line)
	}
	return TableData{Columns: cols, Rows: out}, rows.Err()
}

func isUndefinedRelation(err error) bool {
	var pe *pgconn.PgError
	return errors.As(err, &pe) && pe.Code == "42P01"
}

// pgBoolText parses bool columns selected as ::text (t/f, true/false).
func pgBoolText(s string) bool {
	s = strings.TrimSpace(strings.ToLower(s))
	return s == "t" || s == "true" || s == "on" || s == "yes" || s == "1"
}

// fetchPublisherDetail queries the primary for slot, publications, WAL sender stats.
func fetchPublisherDetail(ctx context.Context, pconn *pgx.Conn, slotName, subname string, pubNames []string) []string {
	var lines []string

	lines = append(lines, "pg_replication_slots (logical)")
	rowSlot := pconn.QueryRow(ctx, `
SELECT COALESCE(s.slot_name::text, ''),
       COALESCE(s.active::text, ''),
       COALESCE(s.active_pid::text, ''),
       COALESCE(s.plugin::text, ''),
       COALESCE((SELECT datname::text FROM pg_database d WHERE d.oid = s.datoid), ''),
       COALESCE(s.restart_lsn::text, ''),
       COALESCE(s.confirmed_flush_lsn::text, ''),
       COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), s.confirmed_flush_lsn)::bigint::text, ''),
       COALESCE(s.wal_status::text, ''),
       COALESCE(s.safe_wal_size::text, ''),
       COALESCE(s.two_phase::text, '')
FROM pg_replication_slots s
WHERE s.slot_type = 'logical' AND s.slot_name = $1`, slotName)
	var sln, activeStr, apid, plug, dbname, rlsn, cfls, lag, wst, sws, twoPh string
	err := rowSlot.Scan(&sln, &activeStr, &apid, &plug, &dbname, &rlsn, &cfls, &lag, &wst, &sws, &twoPh)
	if err != nil {
		if err == pgx.ErrNoRows {
			lines = append(lines, "  (no logical slot named "+slotName+")")
		} else {
			lines = append(lines, "  (slot query: "+err.Error()+")")
		}
	} else {
		active := pgBoolText(activeStr)
		lines = append(lines, "  slot_name          = "+sln)
		lines = append(lines, fmt.Sprintf("  active             = %v", active))
		lines = append(lines, "  active_pid         = "+apid)
		lines = append(lines, "  plugin             = "+plug)
		lines = append(lines, "  datoid (db)        = "+dbname)
		lines = append(lines, "  restart_lsn        = "+rlsn)
		lines = append(lines, "  confirmed_flush    = "+cfls)
		lines = append(lines, "  lag_bytes (approx) = "+lag)
		lines = append(lines, "  wal_status         = "+wst)
		lines = append(lines, "  safe_wal_size      = "+sws)
		lines = append(lines, "  two_phase          = "+twoPh)
	}

	lines = append(lines, "")
	lines = append(lines, "pg_publication (publisher)")
	if len(pubNames) == 0 {
		lines = append(lines, "  (no publications on subscription)")
	} else {
		n := 0
		for _, raw := range pubNames {
			pn := strings.TrimSpace(raw)
			if pn == "" {
				continue
			}
			rowPub := pconn.QueryRow(ctx, `
SELECT pubname::text,
       puballtables::text,
       pubinsert::text,
       pubupdate::text,
       pubdelete::text,
       pubtruncate::text
FROM pg_publication WHERE pubname = $1`, pn)
			var name, allS, insS, updS, delS, truncS string
			scanErr := rowPub.Scan(&name, &allS, &insS, &updS, &delS, &truncS)
			if scanErr != nil {
				if scanErr == pgx.ErrNoRows {
					lines = append(lines, "  (no row for publication "+pn+")")
				} else {
					lines = append(lines, "  (query "+pn+": "+scanErr.Error()+")")
				}
				continue
			}
			n++
			lines = append(lines, fmt.Sprintf("  %s  all=%v insert=%v update=%v delete=%v trunc=%v",
				name, pgBoolText(allS), pgBoolText(insS), pgBoolText(updS), pgBoolText(delS), pgBoolText(truncS)))
		}
		if n == 0 {
			lines = append(lines, "  (no matching pg_publication rows — check primary has these publications)")
		}
	}

	lines = append(lines, "")
	lines = append(lines, "pg_stat_replication (WAL sender → subscriber)")
	rowRep := pconn.QueryRow(ctx, `
SELECT COALESCE(application_name::text, ''),
       COALESCE(client_addr::text, ''),
       COALESCE(state::text, ''),
       COALESCE(sent_lsn::text, ''),
       COALESCE(write_lsn::text, ''),
       COALESCE(flush_lsn::text, ''),
       COALESCE(replay_lsn::text, ''),
       COALESCE(sync_state::text, '')
FROM pg_stat_replication
WHERE application_name = $1`, subname)
	var an, ca, st, sent, wr, fl, rep, sync string
	err = rowRep.Scan(&an, &ca, &st, &sent, &wr, &fl, &rep, &sync)
	if err != nil {
		if err == pgx.ErrNoRows {
			lines = append(lines, "  (no row — subscription name may not match application_name)")
		} else {
			lines = append(lines, "  (query: "+err.Error()+")")
		}
	} else {
		lines = append(lines, "  application_name = "+an)
		lines = append(lines, "  client_addr      = "+ca)
		lines = append(lines, "  state            = "+st)
		lines = append(lines, "  sent_lsn         = "+sent)
		lines = append(lines, "  write_lsn        = "+wr)
		lines = append(lines, "  flush_lsn        = "+fl)
		lines = append(lines, "  replay_lsn       = "+rep)
		lines = append(lines, "  sync_state       = "+sync)
	}

	lines = append(lines, "")
	lines = append(lines, "pg_stat_activity (walsender for this subscription)")
	rowsWal, err := pconn.Query(ctx, `
SELECT pid::text,
       COALESCE(state::text, ''),
       COALESCE(wait_event_type::text, ''),
       COALESCE(wait_event::text, ''),
       COALESCE(backend_start::text, '')
FROM pg_stat_activity
WHERE backend_type = 'walsender' AND application_name = $1`, subname)
	if err != nil {
		lines = append(lines, "  (query: "+err.Error()+")")
		return lines
	}
	defer rowsWal.Close()
	nw := 0
	for rowsWal.Next() {
		var pid, state, wet, wev, bs string
		if err := rowsWal.Scan(&pid, &state, &wet, &wev, &bs); err != nil {
			lines = append(lines, "  (scan: "+err.Error()+")")
			break
		}
		nw++
		lines = append(lines, fmt.Sprintf("  pid=%s state=%s wait=%s/%s start=%s", pid, state, wet, wev, bs))
	}
	if err := rowsWal.Err(); err != nil {
		lines = append(lines, "  (rows: "+err.Error()+")")
	}
	if nw == 0 {
		lines = append(lines, "  (no walsender row — subscription disabled or not connected)")
	}

	return lines
}

// FetchSubscriptionDetail loads subscriber stats on the left and publisher stats on the right.
func FetchSubscriptionDetail(ctx context.Context, subscriberJDBC, primaryJDBC, subname string) (SubscriptionDetail, error) {
	sURL, err := connurl.PostgresFromJDBC(subscriberJDBC)
	if err != nil {
		return SubscriptionDetail{}, err
	}
	conn, err := pgx.Connect(ctx, sURL)
	if err != nil {
		return SubscriptionDetail{}, err
	}
	defer conn.Close(ctx)

	var lines []string
	var subEnabled bool
	var replicationOriginName string
	slotNameForPrimary := subname
	var pubNames []string

	row := conn.QueryRow(ctx, `
SELECT COALESCE(oid::text, ''), COALESCE(subname::text, ''), COALESCE(subowner::regrole::text, ''), subenabled::text,
       COALESCE(subconninfo::text, ''), COALESCE(subslotname::text, ''), COALESCE(subsynccommit::text, ''),
       COALESCE(subpublications::text, ''), COALESCE(subbinary::text, '')
FROM pg_subscription WHERE subname = $1`, subname)
	var oid, sn, owner, enabledStr, subconn, slot, sync, pubs, bin string
	err = row.Scan(&oid, &sn, &owner, &enabledStr, &subconn, &slot, &sync, &pubs, &bin)
	if err != nil {
		if err == pgx.ErrNoRows {
			lines = append(lines, "No row in pg_subscription for subname = "+subname)
		} else {
			return SubscriptionDetail{}, err
		}
	} else {
		subEnabled = pgBoolText(enabledStr)
		replicationOriginName = "pg_" + oid
		lines = append(lines, "pg_subscription (catalog)")
		lines = append(lines, "  oid               = "+oid)
		lines = append(lines, "  subname           = "+sn)
		lines = append(lines, "  subowner          = "+owner)
		lines = append(lines, fmt.Sprintf("  subenabled        = %v", subEnabled))
		lines = append(lines, "  subconninfo       = "+subconn)
		lines = append(lines, "  subslotname       = "+slot)
		lines = append(lines, "  subsynccommit     = "+sync)
		lines = append(lines, "  subpublications   = "+pubs)
		lines = append(lines, "  subbinary         = "+bin)
		slotNameForPrimary = slot
		if strings.TrimSpace(slotNameForPrimary) == "" {
			slotNameForPrimary = sn
		}
	}

	rowsPn, err := conn.Query(ctx, `SELECT unnest(subpublications)::text FROM pg_subscription WHERE subname = $1`, subname)
	if err != nil {
		return SubscriptionDetail{}, err
	}
	defer rowsPn.Close()
	for rowsPn.Next() {
		var p string
		if err := rowsPn.Scan(&p); err != nil {
			return SubscriptionDetail{}, err
		}
		pubNames = append(pubNames, strings.TrimSpace(p))
	}
	if err := rowsPn.Err(); err != nil {
		return SubscriptionDetail{}, err
	}

	lines = append(lines, "")
	lines = append(lines, "pg_stat_subscription (runtime, one block per worker)")
	rowsSub, err := conn.Query(ctx, `
SELECT COALESCE(subname::text, ''),
       COALESCE(pid::text, ''),
       COALESCE(leader_pid::text, ''),
       COALESCE(
         CASE
           WHEN relid IS NULL THEN ''
           WHEN relid = 0 THEN '0'
           ELSE relid::regclass::text
         END, ''),
       COALESCE(received_lsn::text, ''),
       COALESCE(last_msg_send_time::text, ''),
       COALESCE(last_msg_receipt_time::text, ''),
       COALESCE(latest_end_lsn::text, ''),
       COALESCE(latest_end_time::text, '')
FROM pg_stat_subscription WHERE subname = $1
ORDER BY pid NULLS LAST`, subname)
	if err != nil {
		return SubscriptionDetail{}, err
	}
	defer rowsSub.Close()
	n := 0
	for rowsSub.Next() {
		var p1, p2, p3, p4, p5, p6, p7, p8, p9 string
		if err := rowsSub.Scan(&p1, &p2, &p3, &p4, &p5, &p6, &p7, &p8, &p9); err != nil {
			return SubscriptionDetail{}, err
		}
		n++
		lines = append(lines, fmt.Sprintf("  --- worker #%d ---", n))
		lines = append(lines, "  subname           = "+p1)
		lines = append(lines, "  pid               = "+p2)
		lines = append(lines, "  leader_pid        = "+p3)
		lines = append(lines, "  relid             = "+p4)
		lines = append(lines, "  received_lsn      = "+p5)
		lines = append(lines, "  last_msg_send     = "+p6)
		lines = append(lines, "  last_msg_receipt  = "+p7)
		lines = append(lines, "  latest_end_lsn    = "+p8)
		lines = append(lines, "  latest_end_time   = "+p9)
	}
	if err := rowsSub.Err(); err != nil {
		return SubscriptionDetail{}, err
	}
	if n == 0 {
		lines = append(lines, "  (no row)")
	}

	lines = append(lines, "")
	lines = append(lines, "pg_stat_subscription_stats (apply/sync error counters; PG 15+)")
	rowStats := conn.QueryRow(ctx, `
SELECT COALESCE(subname::text, ''),
       COALESCE(apply_error_count::text, ''),
       COALESCE(sync_error_count::text, ''),
       COALESCE(stats_reset::text, '')
FROM pg_stat_subscription_stats WHERE subname = $1`, subname)
	var st1, st2, st3, st4 string
	err = rowStats.Scan(&st1, &st2, &st3, &st4)
	if err != nil {
		if err == pgx.ErrNoRows {
			lines = append(lines, "  (no row)")
		} else if isUndefinedRelation(err) {
			lines = append(lines, "  (view not available on this server version)")
		} else {
			return SubscriptionDetail{}, err
		}
	} else {
		lines = append(lines, "  subname            = "+st1)
		lines = append(lines, "  apply_error_count  = "+st2)
		lines = append(lines, "  sync_error_count   = "+st3)
		lines = append(lines, "  stats_reset        = "+st4)
	}

	lines = append(lines, "")
	lines = append(lines, "pg_subscription_rel (per-table sync state on subscriber)")
	rowsRel, err := conn.Query(ctx, `
SELECT sr.srrelid::regclass::text,
       sr.srsubstate::text,
       CASE sr.srsubstate::text
         WHEN 'i' THEN 'initialize'
         WHEN 'd' THEN 'copying data'
         WHEN 'f' THEN 'finished copy'
         WHEN 's' THEN 'synchronized'
         WHEN 'r' THEN 'ready'
         ELSE sr.srsubstate::text
       END,
       COALESCE(sr.srsublsn::text, '')
FROM pg_subscription_rel sr
JOIN pg_subscription s ON s.oid = sr.srsubid
WHERE s.subname = $1
ORDER BY 1`, subname)
	if err != nil {
		return SubscriptionDetail{}, err
	}
	defer rowsRel.Close()
	nrel := 0
	for rowsRel.Next() {
		var relname, st, desc, lsn string
		if err := rowsRel.Scan(&relname, &st, &desc, &lsn); err != nil {
			return SubscriptionDetail{}, err
		}
		nrel++
		lines = append(lines, fmt.Sprintf("  %-32s  state=%s (%s)  srsublsn=%s", relname, st, desc, lsn))
	}
	if err := rowsRel.Err(); err != nil {
		return SubscriptionDetail{}, err
	}
	if nrel == 0 {
		lines = append(lines, "  (no rows)")
	}

	lines = append(lines, "")
	lines = append(lines, "logical replication workers (pg_stat_activity)")
	rowsAct, err := conn.Query(ctx, `
SELECT DISTINCT ON (a.pid)
       a.pid::text,
       COALESCE(a.state::text, ''),
       COALESCE(a.wait_event_type::text, ''),
       COALESCE(a.wait_event::text, ''),
       COALESCE(a.query_start::text, '')
FROM pg_stat_activity a
WHERE a.backend_type = 'logical replication worker'
  AND a.pid IN (
    SELECT ps.pid FROM pg_stat_subscription ps
    WHERE ps.subname = $1 AND ps.pid IS NOT NULL
    UNION
    SELECT ps.leader_pid FROM pg_stat_subscription ps
    WHERE ps.subname = $1 AND ps.leader_pid IS NOT NULL
  )
ORDER BY a.pid`, subname)
	if err != nil {
		return SubscriptionDetail{}, err
	}
	defer rowsAct.Close()
	nact := 0
	for rowsAct.Next() {
		var pid, state, wet, wev, qs string
		if err := rowsAct.Scan(&pid, &state, &wet, &wev, &qs); err != nil {
			return SubscriptionDetail{}, err
		}
		nact++
		lines = append(lines, fmt.Sprintf("  pid=%s  state=%s  wait=%s/%s  query_start=%s", pid, state, wet, wev, qs))
	}
	if err := rowsAct.Err(); err != nil {
		return SubscriptionDetail{}, err
	}
	if nact == 0 {
		lines = append(lines, "  (no matching workers — subscription may be idle or disabled)")
	}

	var pubLines []string
	if strings.TrimSpace(primaryJDBC) == "" {
		pubLines = append(pubLines, "(no primary URL in config)")
	} else if strings.TrimSpace(slotNameForPrimary) == "" {
		pubLines = append(pubLines, "(no slot name — need subscription row)")
	} else {
		pURL, err := connurl.PostgresFromJDBC(primaryJDBC)
		if err != nil {
			pubLines = append(pubLines, "(invalid primary JDBC: "+err.Error()+")")
		} else {
			pconn, err := pgx.Connect(ctx, pURL)
			if err != nil {
				pubLines = append(pubLines, "(cannot connect to primary: "+err.Error()+")")
			} else {
				defer pconn.Close(ctx)
				pubLines = fetchPublisherDetail(ctx, pconn, slotNameForPrimary, subname, pubNames)
			}
		}
	}

	return SubscriptionDetail{
		Title:                 "Subscription: " + subname,
		SubscriberLines:       lines,
		PublisherLines:        pubLines,
		SubEnabled:            subEnabled,
		ReplicationOriginName: replicationOriginName,
		PrimarySlotName:       slotNameForPrimary,
	}, nil
}

func FormatBytes(n int64) string {
	switch {
	case n >= 1_000_000_000:
		return fmt.Sprintf("%.2f GB", float64(n)/1e9)
	case n >= 1_000_000:
		return fmt.Sprintf("%.2f MB", float64(n)/1e6)
	case n >= 1_000:
		return fmt.Sprintf("%.2f kB", float64(n)/1e3)
	default:
		return strconv.FormatInt(n, 10) + " B"
	}
}

func MaskJDBC(u string) string {
	return strings.ReplaceAll(u, "password=", "password=***")
}

func SubnameAt(table TableData, rowIdx int) string {
	if rowIdx < 0 || rowIdx >= len(table.Rows) {
		return ""
	}
	ix := -1
	for i, c := range table.Columns {
		if c == "subname" {
			ix = i
			break
		}
	}
	if ix < 0 || ix >= len(table.Rows[rowIdx]) {
		return ""
	}
	return strings.TrimSpace(table.Rows[rowIdx][ix])
}
