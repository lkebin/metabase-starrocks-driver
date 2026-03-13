# AGENTS.md — Metabase StarRocks Driver

## Project Overview

A community Metabase database driver plugin for [StarRocks](https://www.starrocks.io/). Written in Clojure, it extends Metabase's `sql-jdbc` driver (not the MySQL driver directly) to work around StarRocks incompatibilities like unsupported `SHOW GRANTS FOR CURRENT_USER` and to add multi-catalog (`catalog.database`) support.

The driver uses the MariaDB JDBC client (`org.mariadb.jdbc`) for MySQL-protocol connectivity to StarRocks FE (port 9030).

## Repository Structure

```
metabase-starrocks-driver/
├── deps.edn                              # Clojure deps & build alias
├── build.clj                             # tools.build script (clean, jar, uber)
├── src/metabase/driver/starrocks.clj     # Entire driver implementation (~740 lines)
├── resources/metabase-plugin.yaml        # Metabase plugin manifest (UI, lazy-load, JDBC registration)
└── .github/workflows/release.yml         # CI: build uber JAR on tag push (v*)
```

This is a single-file driver. **All driver logic lives in `src/metabase/driver/starrocks.clj`.**

## Build Commands

Prerequisites: Clojure CLI (1.11+), JDK 11-21.

```bash
# Build uber JAR (includes MariaDB JDBC driver) — primary build target
clojure -T:build uber
# Output: target/starrocks.metabase-driver.jar

# Build source-only JAR (no deps, Metabase compiles at runtime)
clojure -T:build jar

# Clean build artifacts
clojure -T:build clean
```

## Testing

There is **no automated test suite** yet. Testing is manual:

1. Build the uber JAR: `clojure -T:build uber`
2. Copy JAR to Metabase `plugins/` directory
3. Restart Metabase
4. Add a StarRocks database connection in Admin > Databases
5. Verify: database sync completes, tables appear, queries run

If you add tests, use `clojure.test` and run with:
```bash
clojure -M:test                           # run all tests (alias must be added to deps.edn)
clojure -M:test -n my.test.namespace      # run a single test namespace
```

## Linting

No linter is configured in CI. The project has `.clj-kondo/` and `.lsp/` cache directories, so clj-kondo and clojure-lsp are expected for local development:

```bash
clj-kondo --lint src                      # lint all source
clj-kondo --lint src/metabase/driver/starrocks.clj  # lint single file
```

## Releasing

Releases are automated via GitHub Actions on version tags:
```bash
git tag v1.2.3
git push origin v1.2.3
# CI builds uber JAR and creates a GitHub Release with the artifact
```

## Code Style and Conventions

### Clojure Formatting

- **2-space indentation** throughout
- Align map values vertically when the map has multiple keys (see `base-spec` and `connection-details->spec`)
- Use keyword arguments in maps, not string keys
- Use `^:private` metadata on vars/functions that are internal
- Enable `(set! *warn-on-reflection* true)` at the top of every namespace

### Namespace and Imports

```clojure
(ns metabase.driver.starrocks
  "Docstring describing the namespace purpose."
  (:require
   [clojure.java.jdbc :as jdbc]          ; sorted alphabetically
   [clojure.string :as str]
   [metabase.driver :as driver]
   [metabase.driver-api.core :as driver-api]
   ...)
  (:import
   (java.sql Connection ResultSet ...))) ; Java imports in (:import) block
```

- Sort `:require` entries alphabetically
- Use short aliases: `str`, `driver`, `sql.qp`, `h2x`, `log`
- Java classes go in `(:import)` using the list form: `(java.sql Connection ResultSet)`

### Naming Conventions

- **Private helper functions**: `defn-` or `^:private`, prefixed with a descriptive verb (`get-schemas`, `describe-catalog-sql`, `execute-statement-or-prepared-statement-no-max-rows!`)
- **Private constants**: `def ^:private` with a docstring (`starrocks-type->base-type`, `excluded-schemas`)
- **Multimethods**: use Metabase dispatch patterns — `[:starrocks feature]` or `[:starrocks :unit]`
- **SQL builder functions**: named `*-sql` returning SQL strings (`describe-catalog-sql`, `describe-schema-sql`)
- Functions with side effects or that return mutable Java objects end with `!`

### Code Organization

Group related functionality with section header comments:
```clojure
;;; +------------------------------------------------+
;;; |               Section Name                      |
;;; +------------------------------------------------+
```

Sections in order: Driver Features, Connection Details, Type Mappings, Metadata/Sync, Query Processing, Driver Metadata, Connection Testing, Native Query Date Filter Substitution, Parameter Binding, Result Reading.

### Metabase Driver Patterns

- Register the driver: `(driver/register! :starrocks :parent :sql-jdbc)`
- Implement features via `defmethod driver/database-supports?` with `doseq` over a feature map
- Connection specs via `defmethod sql-jdbc.conn/connection-details->spec`
- Type mapping via `sql-jdbc.sync/pattern-based-database-type->base-type` with regex patterns
- Date/time truncation via `defmethod sql.qp/date [:starrocks :unit]` using `:date_trunc`
- Override problematic inherited behavior by returning `nil` (e.g., `current-user-table-privileges`)
- Override `->replacement-snippet-info` for FieldFilter to customize native query parameter substitution

### HoneySQL Usage

- Use `h2x/identifier` to construct SQL identifiers with proper quoting
- Use HoneySQL vector syntax for SQL functions: `[:date_trunc "minute" expr]`
- Use `[:raw ...]` for literal SQL fragments
- Quote style is `:mysql` (backtick quoting)

### Error Handling

- Wrap JDBC calls in `try`/`catch Exception`
- Use `log/warnf` or `log/errorf` for non-fatal errors (e.g., schema access failures)
- Use `ex-info` with a data map for richer error context:
  ```clojure
  (throw (ex-info (str "Error executing query: " (ex-message e))
                  {:driver driver, :sql ..., :params ..., :type ...}
                  e))
  ```
- Connection errors: implement `driver/humanize-connection-error-message` with `re-find` pattern matching

### Java Interop

- Use type hints for reflection avoidance: `^Connection conn`, `^ResultSet rs`, `^Statement stmt`
- Use `with-open` for all JDBC resources (statements, result sets)
- Iterate ResultSets with `loop`/`recur` calling `.next`
- Access columns by name (`.getString rs "Field"`) or index (`.getString rs 1`)

### Key Dependencies

| Dependency | Purpose |
|---|---|
| `org.clojure/clojure 1.11.1` | Language runtime |
| `org.mariadb.jdbc/mariadb-java-client 3.3.2` | JDBC driver for StarRocks (MySQL protocol) |
| `io.github.clojure/tools.build 0.9.6` | Build tooling (`:build` alias) |
| Metabase core (provided at runtime) | `metabase.driver`, `metabase.driver.sql-jdbc.*`, `metabase.util.*` |

### Plugin Manifest (`resources/metabase-plugin.yaml`)

This file defines the driver's UI in Metabase (connection form fields, display name, lazy loading). When adding new connection properties, update this YAML file alongside the Clojure `connection-details->spec` method.

### Important Caveats

- StarRocks does NOT support `SHOW GRANTS FOR CURRENT_USER` — never call MySQL grant-checking code
- Foreign keys are not supported — `describe-table-fks` returns `nil`
- The driver removes database qualification from HoneySQL identifiers to avoid `catalog.db.table.col` in generated SQL
- The `execute-reducible-query` override skips `setMaxRows` which StarRocks JDBC does not handle well
- System schemas `information_schema`, `_statistics_`, `INFORMATION_SCHEMA` are excluded from sync

### Aliyun SLS / External Catalog Caveats

- Aliyun SLS `__time__` column is a `bigint` storing unix epoch seconds, with `Coercion/UNIXSeconds->DateTime` applied by Metabase
- The default Metabase behavior wraps such fields in `FROM_UNIXTIME()` for date comparisons, which prevents SLS from pushing down the time range filter (SLS needs direct integer comparisons on `__time__` for partition pruning)
- The driver overrides `->replacement-snippet-info [:starrocks FieldFilter]` to detect unix-timestamp-coerced fields and generate `__time__ >= <epoch> AND __time__ < <epoch>` instead of `FROM_UNIXTIME(__time__) >= <datetime>`
- `UNIX_TIMESTAMP()` function is NOT available in Aliyun SLS external catalogs
- `__date__` column (timestamp type) is always NULL for all rows in SLS catalogs
- StarRocks has no `TIMESTAMP WITH TIMEZONE` type — OffsetDateTime params must be converted to LocalDateTime in the report timezone before binding
- The `set-timezone-sql` override sets the session timezone so StarRocks interprets naive datetimes correctly
- The `read-column-thunk` overrides handle cases where SLS reports columns as TIMESTAMP/DATETIME in JDBC metadata but the wire value is a bare integer (unix epoch)

### Namespaced Keyword Gotcha

When checking Metabase parameter types like `:date/all-options`, `:date/range`, etc., note that `(name :date/all-options)` returns `"all-options"` (not `"date/all-options"`). The namespace part is `"date"`. Use `(namespace kw)` to check the namespace prefix, not `(name kw)`.
