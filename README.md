# Oracle Special Character Validator

Enterprise validator for detecting disallowed characters in Oracle database tables. Supports resumable validation, multi-database configurations, and adaptive threading.

## Quick Start

```bash
cd special-characters

# Dry run (fast sampling)
python src/validator/special_characters.py --dry-run

# Full validation
python src/validator/special_characters.py

# Resume incomplete run
python src/validator/special_characters.py --resume

# Start scheduler daemon
python src/validator/scheduler_daemon.py &

# View/manage scheduled jobs
python src/validator/scheduler_admin.py list
```

## Features

### Resumable Validation

- **State Tracking:** Maintains state files to resume from where you left off
  - `validation_state.json` - Full validation progress
  - `validation_state_dryrun.json` - Dry-run progress
- **Row-Level Progress:** Tracks row offsets for exact resumption within tables

### Multi-Database Support

- Run validation across multiple Oracle databases simultaneously
- Map schemas to databases via filtering configuration
- Per-database adaptive threading

### Adaptive Threading

- Auto-detects CPU cores and scales thread pools intelligently
- Per-database connection pooling with configurable limits
- Prevents resource exhaustion while maximizing parallelism

### Column Type Validation

Define allowed character sets per semantic column type:

```yaml
column_types:
  person_name: [a-zA-Z0-9 \-'/.,]
  email: [a-zA-Z0-9 `'~=+{}#\^*!@$%&\-_|./]
  address: [a-zA-Z0-9 '+#@%&()\-_:,.'/]
```

### Growth Detection

- Detects table growth during resume operations
- Prevents infinite loops on continuously-growing tables
- Configurable timeouts and limits

### Scheduled Validation

- Periodic validation jobs with 3-level inheritance (table > schema > global)
- Hot-reload configuration without restart
- Job persistence via SQLite

## Configuration (db_config.yaml)

### Database

```yaml
database:
  username: ${env:DB_USERNAME}
  password: ${env:DB_PASSWORD}
  host: oracle.example.com
  port: 1521
  sid: ORCL
  schema: [SCHEMA_NAME_1, SCHEMA_NAME_2, SCHEMA_NAME_3]
  timeout: 120
```

### Filtering

```yaml
filtering:
  SCHEMA_NAME_1:
    include_tables: [TABLE_1, TABLE*_1, TABLE*]
    exclude_tables: [TEMP_*]
  SCHEMA_NAME_2:
    include_tables: [TABLE_1, TABLE_2]
```

### Performance

```yaml
performance:
  max_schema_threads: 0 # Auto-detect
  max_table_workers: 0 # Auto-detect
  max_db_connections: 0 # Auto-detect
  max_violations_per_table: 0 # 0 = scan all
  skip_tables_under_rows: 0 # Skip small tables
  batch_size: 5000
```

### Scheduling

```yaml
scheduling:
  defaults:
    validation_interval: "48h"
  schemas:
    SCHEMA_1:
      validation_interval: "24h"
      tables:
        TABLE_1:
          validation_interval: "12h"
```

## Output

```
validation_results/
├── SCHEMA/
│   ├── TABLE_violations.csv      # All violations found
│   ├── TABLE_summary.csv         # Statistics per column
│   └── TABLE_primary_keys.csv    # PK values for violation rows
└── validation.log                # Run log
```

**CSV Columns:**

- `ROWID` - Row identifier
- `COLUMN_NAME` - Column with violation
- `VIOLATION_COUNT` - Number of disallowed characters
- `SAMPLE_DATA` - First N characters (truncated)

## Running Modes

| Mode    | Speed    | Coverage    | Use Case                 |
| ------- | -------- | ----------- | ------------------------ |
| Dry Run | Fast     | 1% sampling | Analysis, classification |
| Full    | Slow     | 100% rows   | Production audit         |
| Resume  | Variable | Remaining   | Restart interrupted runs |

## Environment Variables

All credentials support dynamic substitution:

```bash
export DB_USERNAME=dbuser
export DB_PASSWORD=dbpass
export DB_HOST=oracle.example.com
python src/validator/special_characters.py
```

## State Management

Fresh run:

```bash
python src/validator/special_characters.py
```

Resume (skip processed tables):

```bash
python src/validator/special_characters.py --resume
```

Start fresh (delete state):

```bash
rm validation_state*.json
python src/validator/special_characters.py
```

## Graceful Shutdown

The validator handles signals properly:

- **Ctrl+C (SIGINT):** Finishes current table, flushes results
- **SIGTERM:** Same as SIGINT
- Results are safely written even if interrupted

## Monitoring

```bash
# View logs in real-time
tail -f validation.log

# Count completed tables
grep "Completed table" validation.log | wc -l

# Check for errors
grep "ERROR\|CRITICAL" validation.log
```

## Dashboard

View results in browser:

```bash
bash start-dashboard.sh
# Open http://localhost:5000
```

Features:

- Schema selector
- Table statistics and violation charts
- Per-column breakdown
- Auto-refresh every 30 seconds

## Performance Tips

1. **Use Dry-Run First:** 10x+ faster for initial analysis

   ```bash
   python src/validator/special_characters.py --dry-run
   ```

2. **Limit Violations:** Stop after finding N violations

   ```yaml
   performance:
     max_violations_per_table: 1000
   ```

3. **Skip Small Tables:** Exclude tables under N rows

   ```yaml
   performance:
     skip_tables_under_rows: 100
   ```

4. **Adjust Batch Size:** Larger = faster I/O, more memory

   ```yaml
   performance_tuning:
     batch_size: 10000
   ```

5. **Disable Growth Detection:** If data is stable
   ```yaml
   growth_detection:
     enabled: false
   ```

## Cleanup

```bash
# Remove outputs and state
rm -rf validation_results/ validation_state*.json

# Remove everything including dependencies
bash clean-all.sh
```

## Troubleshooting

| Issue                    | Solution                                                       |
| ------------------------ | -------------------------------------------------------------- |
| ModuleNotFoundError      | Run `pip install -r requirements.txt`                          |
| Connection timeout       | Increase `database.timeout`, check network                     |
| Out of disk space        | Free space or set `output.min_free_space_gb` lower             |
| Resume not working       | Verify state file exists, check for "unstable" tables          |
| Slow validation          | Use `--dry-run` first, check for CLOB columns                  |
| Growth detection hanging | Reduce `growth_detection.per_table_timeout_seconds` or disable |

## Requirements

- Python 3.11+
- Oracle Instant Client (or oracledb driver)
- 1+ GB free disk space

## Scheduler Management

```bash
# List all jobs
python src/validator/scheduler_admin.py list

# Remove specific job
python src/validator/scheduler_admin.py remove <job_id>

# Reset all jobs
python src/validator/scheduler_admin.py reset --confirm
```

Jobs persist in: `validation_results/scheduler.db` (SQLite)

## Project Structure

```
src/
├── validator/
│   ├── special_characters.py    # Main validator
│   ├── scheduler.py              # Job scheduler
│   ├── scheduler_daemon.py        # Background daemon
│   ├── scheduler_admin.py         # Job management
│   ├── database_pool_manager.py   # Connection pooling
│   ├── thread_coordinator.py      # Thread lifecycle
│   ├── pub_sub.py                 # Event system
│   └── config/                    # Configuration loaders
└── dashboard/
    └── app.py                     # Web UI

validation_results/               # Output directory
db_config.yaml                    # Configuration
```

## License

Enterprise software. All rights reserved.
