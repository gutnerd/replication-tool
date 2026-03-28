# replication-debugger

A terminal UI for inspecting **PostgreSQL logical replication**: lag between the primary’s logical replication slot and the subscriber’s apply worker, `pg_stat_subscription`, and deeper catalog/runtime views side by side (subscriber vs publisher).

---

## Disclaimer

**This is a pet project.** It is not a supported product, has not been security-hardened for production control planes, and may be wrong or incomplete for your PostgreSQL version or deployment. Use it at your own risk. Prefer official tooling and runbooks for anything that affects production data or availability.

---

## Features

### Configuration

- **JSON config** with one or more **environments**, each with:
  - `name` — label shown in the UI 
  - `primary` — JDBC URL to the publisher (primary)
  - `subscriber` — JDBC URL to the subscriber
- **Config file resolution** (first match wins):
  1. Path passed as the first CLI argument
  2. Environment variable `REPLICATION_DEBUGGER_CONFIG`
  3. `replication-debugger.json` in the current directory
  4. `replication-debugger.docker.json` in the current directory  
  If none exist, the app looks for `replication-debugger.json` relative to the working directory.

### Main screen

- **Lag table** — For each subscription name matched between primary logical slots and `pg_stat_subscription`, shows approximate **primary replication lag** (WAL behind confirmed flush) and **subscriber apply lag** (latest end vs received LSN), plus a short LSN hint when available.
- **`pg_stat_subscription`** — Full table for the current environment’s subscriber (columns are queried as text-friendly types for compatibility with `pgx`).
- **Environment switching** — `[` / `]` (also `{` / `}`) cycle through configured environments.
- **Refresh** — `r` reloads lag and `pg_stat_subscription`.
- **Row selection** — Arrow keys or `j` / `k`; **Enter** opens the **subscription detail** view for the selected subscription.

### Subscription detail (two panes)

Left: **subscriber** diagnostics. Right: **publisher** diagnostics (when a primary JDBC URL is set).

**Subscriber-side information** (typical):

- `pg_subscription` catalog row (when present)
- `pg_stat_subscription` workers
- `pg_stat_subscription_stats` (PostgreSQL 15+), with a graceful fallback if the view does not exist
- `pg_subscription_rel` per-table sync state
- Logical replication workers from `pg_stat_activity`

**Publisher-side information** (typical):

- `pg_replication_slots` for the logical slot used by the subscription
- `pg_publication` rows for publications attached to the subscription
- `pg_stat_replication` (WAL sender) filtered by subscription / application name
- `pg_stat_activity` for the walsender

**Detail actions** (keys are shown in the footer; some require the subscription to be disabled or a configured primary URL):

| Key | Action |
|-----|--------|
| `Esc` | Back to main screen |
| `r` | Reload detail |
| `p` | `ALTER SUBSCRIPTION … REFRESH PUBLICATION` |
| `d` | `ALTER SUBSCRIPTION … DISABLE` |
| `R` | Restart replication (`DISABLE` then `ENABLE`) |
| `n` | Set `slot_name = NONE` (confirm; subscription must be disabled) |
| `s` | Set replication slot name (prompt; subscription must be disabled) |
| `a` | Advance replication origin LSN (prompt; subscription must be disabled) |
| `D` | Drop logical replication slot on the **publisher** (confirm) |
| `C` | Create logical replication slot on the **publisher** (`pgoutput`; prompt) |
| `l` | **Logs** — Docker or `kubectl` logs for subscriber and/or publisher containers/pods (see below) |
| `q` | Quit |

### Log viewer (detail only)

Press **`l`** on the subscription detail screen (not while another text prompt is open).

1. **Target:** `[s]` subscriber only · `[p]` publisher only · `[b]` both side-by-side  
2. **Backend:** `[d]` Docker · `[k]` kubectl  
3. Follow the prompts (container name, or pod → namespace → container for Kubernetes).

- Runs `docker logs --tail 500` or `kubectl logs --tail 500` (requires `docker` / `kubectl` on `PATH`).
- **Single pane:** scroll with `j` / `k`, PgUp/PgDn, Home/End, `g` / `G`; **Esc** closes.
- **Both panes:** **Tab** switches which column scrolling applies to; **Esc** closes.

### CLI helper: `replication-restart`

A small companion binary that runs the same **disable/enable** sequence as the TUI’s restart action:

```text
replication-restart <environment> <subscription>
replication-restart <config.json> <environment> <subscription>
```

### Local Docker demo (optional)

The repo includes `docker-compose.yml` and scripts to run a primary and subscriber PostgreSQL pair with logical replication for development. Copy `.env.example` to `.env` if you want to override host ports (see comments in `docker-compose.yml` and `docker/setup-replication.sh`). This is intended for local experimentation, not production.

---

## Build

Requires **Go 1.22+**.

```bash
go build -o replication-debugger ./cmd/replication-debugger
go build -o replication-restart ./cmd/replication-restart
```

## Run

```bash
./replication-debugger
# or
./replication-debugger /path/to/config.json
```

Copy `replication-debugger.example.json` to `replication-debugger.json` and edit JDBC URLs for your primary and subscriber.

---

## Limitations (non-exhaustive)

- JDBC URLs are parsed into PostgreSQL connection strings internally; exotic JDBC options may not map.
- Publisher views need appropriate privileges and network reachability from your machine.
- Log commands execute on the host where the TUI runs (`docker` / `kubectl`); they are not executed *inside* the database servers by the app.
- Behavior depends on PostgreSQL version (e.g. `pg_stat_subscription_stats` exists only from PG15).
