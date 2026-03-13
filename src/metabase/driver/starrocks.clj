(ns metabase.driver.starrocks
  "StarRocks driver for Metabase.

   Extends the MySQL driver with StarRocks-specific functionality:
   - Fixes the SHOW GRANTS FOR CURRENT_USER incompatibility
   - Adds proper catalog support for multi-catalog environments
   - Handles StarRocks-specific metadata queries

   Based on Metabase's Starburst driver patterns for catalog handling."
  (:require
   [clojure.java.jdbc :as jdbc]
   [clojure.string :as str]
   [java-time.api :as t]
   [metabase.driver :as driver]
   [metabase.driver-api.core :as driver-api]
   [metabase.driver.common.parameters :as params]
   [metabase.driver.sql-jdbc.connection :as sql-jdbc.conn]
   [metabase.driver.sql-jdbc.execute :as sql-jdbc.execute]
   [metabase.driver.sql-jdbc.sync :as sql-jdbc.sync]
   [metabase.driver.sql.parameters.substitution :as sql.params.substitution]
   [metabase.driver.sql.query-processor :as sql.qp]
    [metabase.driver.common.parameters.dates :as params.dates]
   [metabase.util.honey-sql-2 :as h2x]
   [metabase.util.log :as log])
  (:import
   (java.sql
    Connection
    ResultSet
    ResultSetMetaData
    SQLFeatureNotSupportedException
    Statement
    Types)
   (java.time
    Instant
    LocalDate
    LocalDateTime
    LocalTime
    OffsetDateTime
    OffsetTime
    ZoneId
    ZoneOffset
    ZonedDateTime)
   (metabase.driver.common.parameters FieldFilter)))

(set! *warn-on-reflection* true)

;; Register StarRocks as a driver that extends sql-jdbc (not mysql directly to avoid inheriting SHOW GRANTS behavior)
(driver/register! :starrocks :parent :sql-jdbc)

;;; +----------------------------------------------------------------------------------------------------------------+
;;; |                                          Driver Features                                                        |
;;; +----------------------------------------------------------------------------------------------------------------+

;; Declare what features StarRocks supports
(doseq [[feature supported?] {:set-timezone                    true
                              :basic-aggregations              true
                              :standard-deviation-aggregations true
                              :expressions                     true
                              :native-parameters               true
                              :expression-aggregations         true
                              :binning                         true
                              :foreign-keys                    false
                              :nested-field-columns            false
                              :connection/multiple-databases   true
                              :metadata/key-constraints        false
                              :now                             true
                              :datetime-diff                   true
                              :temporal-extract                true
                              :date-arithmetics                true
                              :advanced-math-expressions       true}]
  (defmethod driver/database-supports? [:starrocks feature] [_ _ _] supported?))

;;; +----------------------------------------------------------------------------------------------------------------+
;;; |                                          Connection Details                                                     |
;;; +----------------------------------------------------------------------------------------------------------------+

(defmethod sql-jdbc.conn/connection-details->spec :starrocks
  [_ {:keys [host port catalog dbname user password additional-options]
      :or   {host "localhost"
             port 9030
             catalog "default_catalog"}}]
  (let [;; Build the database name as catalog.database if both are provided
        ;; For external catalogs, StarRocks requires catalog.database format
        ;; If only catalog is provided, we use catalog.information_schema as a valid connection target
        ;; This allows us to connect and then query SHOW DATABASES to list all databases
        catalog-trimmed (when catalog (str/trim catalog))
        dbname-trimmed (when dbname (str/trim dbname))

        db-name (cond
                  ;; Both catalog and database provided
                  (and (not (str/blank? catalog-trimmed))
                       (not (str/blank? dbname-trimmed)))
                  (str catalog-trimmed "." dbname-trimmed)

                  ;; Only catalog provided - use information_schema as connection target
                  ;; This is a system database that always exists in every catalog
                  (not (str/blank? catalog-trimmed))
                  (str catalog-trimmed ".information_schema")

                  ;; Fallback to default_catalog
                  :else
                  "default_catalog.information_schema")

        ;; Base JDBC spec using MariaDB driver (MySQL compatible)
        base-spec {:classname   "org.mariadb.jdbc.Driver"
                   :subprotocol "mysql"
                   :subname     (str "//" host ":" port "/" db-name)
                   :user        user
                   :password    password
                   ;; StarRocks-specific settings
                   :tinyInt1isBit "false"
                   :yearIsDateType "false"
                   :serverTimezone "UTC"
                   :useSSL "false"
                   :allowPublicKeyRetrieval "true"
                   :zeroDateTimeBehavior "convertToNull"}]
    ;; Merge any additional options
    (if (and additional-options (not (str/blank? additional-options)))
      (merge base-spec
             (into {}
                   (for [pair (str/split additional-options #"&")
                         :when (not (str/blank? pair))]
                     (let [[k v] (str/split pair #"=" 2)]
                       [(keyword k) (or v "")]))))
      base-spec)))

;;; +----------------------------------------------------------------------------------------------------------------+
;;; |                                          Type Mappings                                                          |
;;; +----------------------------------------------------------------------------------------------------------------+

(def ^:private starrocks-type->base-type
  "Map of StarRocks types to Metabase base types."
  (sql-jdbc.sync/pattern-based-database-type->base-type
   [[#"(?i)^boolean$"                  :type/Boolean]
    [#"(?i)^tinyint$"                  :type/Integer]
    [#"(?i)^smallint$"                 :type/Integer]
    [#"(?i)^int$"                      :type/Integer]
    [#"(?i)^bigint$"                   :type/BigInteger]
    [#"(?i)^largeint$"                 :type/BigInteger]
    [#"(?i)^float$"                    :type/Float]
    [#"(?i)^double$"                   :type/Float]
    [#"(?i)^decimal.*"                 :type/Decimal]
    [#"(?i)^varchar.*"                 :type/Text]
    [#"(?i)^char.*"                    :type/Text]
    [#"(?i)^string$"                   :type/Text]
    [#"(?i)^text$"                     :type/Text]
    [#"(?i)^json$"                     :type/JSON]
    [#"(?i)^date$"                     :type/Date]
    [#"(?i)^datetime$"                 :type/DateTime]
    [#"(?i)^timestamp$"                :type/DateTime]
    [#"(?i)^array.*"                   :type/Array]
    [#"(?i)^map.*"                     :type/Dictionary]
    [#"(?i)^struct.*"                  :type/*]
    [#"(?i)^bitmap$"                   :type/*]
    [#"(?i)^hll$"                      :type/*]
    [#"(?i)^percentile$"               :type/*]
    [#".*"                             :type/*]]))

(defmethod sql-jdbc.sync/database-type->base-type :starrocks
  [_ field-type]
  (starrocks-type->base-type field-type))

;;; +----------------------------------------------------------------------------------------------------------------+
;;; |                                          Metadata / Sync                                                        |
;;; +----------------------------------------------------------------------------------------------------------------+

;; Strip schema/database qualification from ALL identifiers at the lowest level.
;; The JDBC connection is already scoped to catalog.database, so schema prefixes are
;; redundant and break some external catalogs (e.g., Aliyun SLS).
;;
;; h2x identifiers are vectors: [::h2x/identifier <type> ["schema" "table" "col"]]
;; This override intercepts them before they get wrapped in ::typed, :cast, :date_trunc, etc.,
;; so it catches every case (SELECT, FROM, WHERE, JOIN, temporal bucketing, coercions).
;;
;; For :field identifiers with 3+ components: ["schema" "table" "col"] -> ["table" "col"]
;; For :table identifiers with 2+ components: ["schema" "table"]       -> ["table"]
(defmethod sql.qp/->honeysql [:starrocks ::h2x/identifier]
  [_driver [_tag identifier-type components :as identifier]]
  (cond
    ;; Field: strip leading schema from schema.table.column -> table.column
    (and (= :field identifier-type)
         (> (count components) 2))
    [::h2x/identifier identifier-type (subvec components 1)]

    ;; Table: strip leading schema from schema.table -> table
    (and (= :table identifier-type)
         (> (count components) 1))
    [::h2x/identifier identifier-type (subvec components 1)]

    ;; Everything else: pass through unchanged
    :else
    identifier))

;; Override table metadata -> HoneySQL to omit the schema from the FROM clause.
;; Metabase dispatches on :metadata/table when building FROM and JOIN sources.
;; The default [:sql :metadata/table] builds (h2x/identifier :table schema table-name),
;; which would then be stripped by the ::h2x/identifier override above, but we short-circuit
;; here to avoid constructing the schema-qualified identifier in the first place.
(defmethod sql.qp/->honeysql [:starrocks :metadata/table]
  [driver table]
  (let [{table-name :name} table]
    (sql.qp/->honeysql driver (h2x/identifier :table table-name))))

;; Schemas to exclude from sync
(def ^:private excluded-schemas
  #{"information_schema" "_statistics_" "INFORMATION_SCHEMA"})

(defn- execute-statement-or-prepared-statement-no-max-rows!  ^ResultSet [driver ^Statement stmt params sql]
  (if (and (driver/database-supports? driver :jdbc/statements nil) (empty? params))
    (sql-jdbc.execute/execute-statement! driver stmt sql)
    (sql-jdbc.execute/execute-prepared-statement! driver stmt)))

(defmethod driver/execute-reducible-query :starrocks
  [driver {{sql :query, params :params} :native, :as outer-query} _context respond]
  {:pre [(string? sql) (seq sql)]}
  (let [database (driver-api/database (driver-api/metadata-provider))
        sql      (if (get-in database [:details :include-user-id-and-hash] true)
                   (->> (driver-api/query->remark driver outer-query)
                        (sql-jdbc.execute/inject-remark driver sql))
                   sql)
        _max-rows (driver-api/determine-query-max-rows outer-query)]
    (log/debugf "StarRocks executing SQL:\n%s\nparams: %s" sql (pr-str params))
    (sql-jdbc.execute/do-with-connection-with-options
     driver
     database
     {:session-timezone (driver-api/report-timezone-id-if-supported driver database)}
     (fn [^Connection conn]
       (with-open [stmt          (sql-jdbc.execute/statement-or-prepared-statement
                                  driver conn sql params (driver-api/canceled-chan))
                   ^ResultSet rs (try
                                   ;; 关键改动：调用不带 setMaxRows 的版本
                                   (execute-statement-or-prepared-statement-no-max-rows!
                                    driver stmt params sql)
                                   (catch Throwable e
                                     (throw (ex-info (str "Error executing query: " (ex-message e))
                                                     {:driver driver
                                                      :sql    (str/split-lines (driver/prettify-native-form driver sql))
                                                      :params params
                                                      :type   driver-api/qp.error-type.invalid-query}
                                                     e))))]
         (let [rsmeta           (.getMetaData rs)
               results-metadata {:cols (sql-jdbc.execute/column-metadata driver rsmeta)}]
           (try
             (respond results-metadata
                      (sql-jdbc.execute/reducible-rows driver rs rsmeta (driver-api/canceled-chan)))
             (finally
               ;; 保留上游的取消逻辑
               (when-not (= :vertica driver)
                 (try (.cancel stmt)
                      (catch SQLFeatureNotSupportedException _
                        (log/warnf "Statement.cancel not supported by %s" (name driver)))
                      (catch Throwable _
                        (log/warn "Statement cancellation failed."))))))))))))


;; CRITICAL: Override current-user-table-privileges to avoid SHOW GRANTS FOR CURRENT_USER
;; StarRocks doesn't support this MySQL syntax
(defmethod sql-jdbc.sync/current-user-table-privileges :starrocks
  [_driver _conn-spec & _options]
  ;; Return nil to skip privilege checking - StarRocks handles permissions differently
  nil)

(defn- describe-catalog-sql
  "The SHOW DATABASES statement that will list all schemas/databases for the current catalog."
  [_driver]
  "SHOW DATABASES")

(defn- describe-schema-sql
  "The SHOW TABLES statement that will list all tables for the given schema/database."
  [_driver schema]
  (str "SHOW TABLES FROM `" schema "`"))

(defn- describe-table-sql
  "The DESCRIBE statement that will list information about the given table."
  [_driver table]
  (str "DESCRIBE `" table "`"))

(defn- get-schemas
  "Gets all schemas/databases in the current catalog."
  [driver ^Connection conn]
  (with-open [stmt (.createStatement conn)]
    (let [sql (describe-catalog-sql driver)
          rs  (.executeQuery stmt sql)]
      (loop [schemas []]
        (if (.next ^ResultSet rs)
          (let [schema-name (.getString ^ResultSet rs 1)]
            (recur (if (contains? excluded-schemas schema-name)
                     schemas
                     (conj schemas schema-name))))
          schemas)))))

(defn- get-tables-in-schema
  "Gets all tables in the given schema/database."
  [driver ^Connection conn schema]
  (try
    (with-open [stmt (.createStatement conn)]
      (let [sql (describe-schema-sql driver schema)
            rs  (.executeQuery stmt sql)]
        (loop [tables []]
          (if (.next ^ResultSet rs)
            (recur (conj tables {:name   (.getString ^ResultSet rs 1)
                                 :schema schema}))
            tables))))
    (catch Exception e
      (log/warnf "Could not get tables from schema %s: %s" schema (.getMessage e))
      [])))

(defmethod driver/describe-database :starrocks
  [driver database]
  (sql-jdbc.execute/do-with-connection-with-options
   driver
   database
   nil
   (fn [^Connection conn]
     (let [schemas (get-schemas driver conn)
           tables  (into #{}
                         (mapcat (fn [schema]
                                   (get-tables-in-schema driver conn schema)))
                         schemas)]
       {:tables tables}))))

(defmethod driver/describe-table :starrocks
  [driver database {schema :schema, table-name :name}]
  (sql-jdbc.execute/do-with-connection-with-options
   driver
   database
   nil
   (fn [^Connection conn]
     (with-open [stmt (.createStatement conn)]
       (let [sql (describe-table-sql driver table-name)
             rs  (.executeQuery stmt sql)]
         {:schema schema
          :name   table-name
          :fields (loop [fields []
                         idx 0]
                    (if (.next ^ResultSet rs)
                      (let [col-name (.getString ^ResultSet rs "Field")
                            col-type (.getString ^ResultSet rs "Type")]
                        (recur (conj fields {:name              col-name
                                             :database-type     col-type
                                             :base-type         (starrocks-type->base-type col-type)
                                             :database-position idx})
                               (inc idx)))
                      (set fields)))})))))

;;; The StarRocks JDBC doesn't support foreign keys
(defmethod driver/describe-table-fks :starrocks
  [_driver _database _table]
  nil)

;;; +----------------------------------------------------------------------------------------------------------------+
;;; |                                          Query Processing                                                       |
;;; +----------------------------------------------------------------------------------------------------------------+

;; Use MySQL-style quoting since StarRocks is MySQL-compatible
(defmethod sql.qp/quote-style :starrocks [_] :mysql)

;; Date/time handling
(defmethod sql.qp/unix-timestamp->honeysql [:starrocks :seconds]
  [_ _ expr]
  [:from_unixtime expr])

(defmethod sql.qp/unix-timestamp->honeysql [:starrocks :milliseconds]
  [_ _ expr]
  [:from_unixtime [:/ expr 1000]])

(defmethod sql.qp/current-datetime-honeysql-form :starrocks
  [_]
  :%now)

(defmethod sql.qp/date [:starrocks :default] [_ _ expr] expr)

(defmethod sql.qp/date [:starrocks :minute]
  [_ _ expr]
  [:date_trunc "minute" expr])

(defmethod sql.qp/date [:starrocks :hour]
  [_ _ expr]
  [:date_trunc "hour" expr])

(defmethod sql.qp/date [:starrocks :day]
  [_ _ expr]
  [:date_trunc "day" expr])

(defmethod sql.qp/date [:starrocks :week]
  [_ _ expr]
  [:date_trunc "week" expr])

(defmethod sql.qp/date [:starrocks :month]
  [_ _ expr]
  [:date_trunc "month" expr])

(defmethod sql.qp/date [:starrocks :quarter]
  [_ _ expr]
  [:date_trunc "quarter" expr])

(defmethod sql.qp/date [:starrocks :year]
  [_ _ expr]
  [:date_trunc "year" expr])

(defmethod sql.qp/date [:starrocks :minute-of-hour] [_ _ expr] [:minute expr])
(defmethod sql.qp/date [:starrocks :hour-of-day]   [_ _ expr] [:hour expr])
(defmethod sql.qp/date [:starrocks :day-of-month]  [_ _ expr] [:day expr])
(defmethod sql.qp/date [:starrocks :month-of-year] [_ _ expr] [:month expr])
(defmethod sql.qp/date [:starrocks :year-of-era]   [_ _ expr] [:year expr])
(defmethod sql.qp/date [:starrocks :day-of-week]   [_ _ expr] [:dayofweek expr])
(defmethod sql.qp/date [:starrocks :week-of-year]  [_ _ expr] [:week expr])
(defmethod sql.qp/date [:starrocks :quarter-of-year] [_ _ expr] [:quarter expr])

(defmethod sql.qp/add-interval-honeysql-form :starrocks
  [_ hsql-form amount unit]
  [:date_add hsql-form [:interval amount (keyword (name unit))]])

(defmethod sql.qp/datetime-diff [:starrocks :year]
  [_ unit x y]
  [:timestampdiff [:raw (name unit)] x y])

(defmethod sql.qp/datetime-diff [:starrocks :month]
  [_ unit x y]
  [:timestampdiff [:raw (name unit)] x y])

(defmethod sql.qp/datetime-diff [:starrocks :day]
  [_ unit x y]
  [:datediff y x])

(defmethod sql.qp/datetime-diff [:starrocks :hour]
  [_ unit x y]
  [:timestampdiff [:raw (name unit)] x y])

(defmethod sql.qp/datetime-diff [:starrocks :minute]
  [_ unit x y]
  [:timestampdiff [:raw (name unit)] x y])

(defmethod sql.qp/datetime-diff [:starrocks :second]
  [_ unit x y]
  [:timestampdiff [:raw (name unit)] x y])

(defmethod sql.qp/cast-temporal-string [:starrocks :Coercion/ISO8601->DateTime]
  [_ _ expr]
  [:cast expr :datetime])

(defmethod sql.qp/cast-temporal-string [:starrocks :Coercion/ISO8601->Date]
  [_ _ expr]
  [:cast expr :date])

(defmethod sql.qp/cast-temporal-string [:starrocks :Coercion/YYYYMMDDHHMMSSString->Temporal]
  [_ _ expr]
  [:cast expr :datetime])

(defmethod sql.qp/cast-temporal-byte [:starrocks :Coercion/YYYYMMDDHHMMSSBytes->Temporal]
  [_ _ expr]
  [:cast expr :datetime])

;;; +----------------------------------------------------------------------------------------------------------------+
;;; |                                          Driver Metadata                                                        |
;;; +----------------------------------------------------------------------------------------------------------------+

(defmethod driver/display-name :starrocks [_]
  "StarRocks")

(defmethod driver/db-start-of-week :starrocks [_]
  :monday)

(defmethod driver/db-default-timezone :starrocks
  [driver database]
  (sql-jdbc.execute/do-with-connection-with-options
   driver
   database
   nil
   (fn [^Connection conn]
     (try
       (with-open [stmt (.createStatement conn)]
         (let [rs (.executeQuery stmt "SELECT @@system_time_zone")]
           (when (.next ^ResultSet rs)
             (.getString ^ResultSet rs 1))))
       (catch Exception _
         "UTC")))))

;;; +----------------------------------------------------------------------------------------------------------------+
;;; |                                          Connection Testing                                                     |
;;; +----------------------------------------------------------------------------------------------------------------+

(defmethod driver/can-connect? :starrocks
  [driver details]
  (try
    (sql-jdbc.conn/with-connection-spec-for-testing-connection [spec [driver details]]
      ;; Just try a simple query to verify connection
      (jdbc/query spec ["SELECT 1"])
      true)
    (catch Exception e
      (log/errorf "StarRocks connection failed: %s" (.getMessage e))
      false)))

(defmethod driver/humanize-connection-error-message :starrocks
  [_ message]
  ;; Ensure message is a string
  (let [msg (if (string? message) message (str message))]
    (cond
      (re-find #"(?i)communications link failure" msg)
      "Unable to connect to StarRocks. Please check that the host and port are correct."

      (re-find #"(?i)access denied" msg)
      "Access denied. Please check your username and password."

      (re-find #"(?i)unknown database" msg)
      "Database not found. Please check the catalog and database names."

      (re-find #"(?i)unknown catalog" msg)
      "Catalog not found. Please check the catalog name."

      :else
      msg)))

;;; +----------------------------------------------------------------------------------------------------------------+
;;; |                                  Native Query Date Filter Substitution                                          |
;;; +----------------------------------------------------------------------------------------------------------------+

;; Override how FieldFilter (template tag dimension) parameters are substituted in native queries
;; when the field has a UNIXTime->Temporal coercion strategy (e.g., __time__ bigint → DateTime).
;;
;; Problem: the default :sql implementation wraps the column in FROM_UNIXTIME() and compares with
;; datetime params:  FROM_UNIXTIME(`__time__`) >= ? AND FROM_UNIXTIME(`__time__`) < ?
;; This prevents Aliyun SLS from pushing down the time range filter, causing it to scan only a
;; tiny recent window instead of the full requested range.
;;
;; Fix: detect unix-timestamp fields and generate direct integer comparisons instead:
;;   `__time__` >= ? AND `__time__` < ?
;; with the datetime params converted to epoch seconds (Long) in Java before binding.

(defn- unix-timestamp-coercion?
  "Returns true if the field has a UNIXTime->Temporal coercion strategy."
  [field]
  (some-> (:coercion-strategy field) (isa? :Coercion/UNIXTime->Temporal)))

(defn- epoch-unit-divisor
  "Returns the divisor to convert epoch value to seconds based on the coercion strategy."
  [coercion-strategy]
  (cond
    (isa? coercion-strategy :Coercion/UNIXMilliSeconds->DateTime) 1000
    (isa? coercion-strategy :Coercion/UNIXMicroSeconds->DateTime) 1000000
    :else                                                         1))

(defn- temporal-str->epoch-seconds
  "Parse a temporal string (ISO-8601 or date-only) to epoch seconds in the given timezone."
  [^String s ^ZoneId zone]
  (try
    ;; Try full ISO-8601 with offset first (e.g., "2026-02-11T00:00:00+08:00")
    (let [odt (OffsetDateTime/parse s)]
      (.toEpochSecond odt))
    (catch Exception _
      (try
        ;; Try LocalDateTime (e.g., "2026-02-11T00:00:00")
        (let [ldt    (LocalDateTime/parse s)
              ^ZoneOffset offset (.getOffset (.getRules zone) ldt)]
          (.toEpochSecond ldt offset))
        (catch Exception _
          (try
            ;; Try date-only (e.g., "2026-02-11")
            (let [ld  (LocalDate/parse s)
                  ldt (.atStartOfDay ld)
                  ^ZoneOffset offset (.getOffset (.getRules zone) ldt)]
              (.toEpochSecond ldt offset))
            (catch Exception _
              nil)))))))

(defn- date-type?
  "Returns true if the parameter type is a date-related type.
   Handles both namespaced keywords like :date/all-options (namespace = \"date\")
   and simple keywords like :date (name = \"date\")."
  [param-type]
  (and (keyword? param-type)
       (or (= "date" (namespace param-type))
           (str/starts-with? (name param-type) "date"))))

(defn- build-raw-field-identifier
  "Build the raw SQL identifier for a field (table.column) without any coercion wrapping.
   Returns a SQL string like `table`.`column`."
  [driver {:keys [table-id name] :as field}]
  (let [;; Build the identifier - just use the column name, possibly with table
        col-name name
        ;; Get the table name if available
        table-name (when table-id
                     (try
                       (:name (driver-api/table (driver-api/metadata-provider) table-id))
                       (catch Exception _ nil)))]
    (if table-name
      ;; Use HoneySQL to format with proper quoting
      (let [hsql-id (h2x/identifier :field table-name col-name)]
        (first (sql.qp/format-honeysql driver hsql-id)))
      ;; Just quote the column name
      (str "`" col-name "`"))))

(defmethod sql.params.substitution/->replacement-snippet-info [:starrocks FieldFilter]
  [driver {:keys [field value] :as field-filter}]
  (let [coercion    (:coercion-strategy field)
        param-type  (:type value)
        effective-t ((some-fn :effective-type :base-type) field)]
    (log/debugf "StarRocks FieldFilter conditions: coercion=%s, unix-ts?=%s, param-type=%s, date-type?=%s, effective-t=%s, temporal?=%s"
               coercion (unix-timestamp-coercion? field) param-type (date-type? param-type)
               effective-t (isa? effective-t :type/Temporal))
    (if (and (unix-timestamp-coercion? field)
             (date-type? param-type)
             (isa? effective-t :type/Temporal))
      ;; Custom path: use raw column with epoch integer comparisons
      (let [date-value   (:value value)
            zone         (try
                           (ZoneId/of (or (driver-api/results-timezone-id) "UTC"))
                           (catch Exception _ (ZoneId/of "UTC")))
            divisor      (epoch-unit-divisor coercion)
            ;; Parse date range
            range-map    (params.dates/date-str->datetime-range date-value effective-t)
            start-str    (:start range-map)
            end-str      (:end range-map)
            ;; Convert to epoch
            start-epoch  (when start-str
                           (some-> (temporal-str->epoch-seconds start-str zone) (* divisor)))
            end-epoch    (when end-str
                           (some-> (temporal-str->epoch-seconds end-str zone) (* divisor)))
            ;; Build raw column SQL
            raw-col      (build-raw-field-identifier driver field)
            ;; Build snippets
            start-clause (when start-epoch
                           (format "%s >= ?" raw-col))
            end-clause   (when end-epoch
                           (format "%s < ?" raw-col))]
        (log/debugf "StarRocks FieldFilter: unix-ts field %s, range %s -> epoch [%s, %s), raw-col: %s"
                   (:name field) date-value start-epoch end-epoch raw-col)
        {:replacement-snippet     (str/join " AND " (remove nil? [start-clause end-clause]))
         :prepared-statement-args (into [] (remove nil? [start-epoch end-epoch]))})
      ;; Default path: delegate to parent :sql implementation
      ((get-method sql.params.substitution/->replacement-snippet-info [:sql FieldFilter])
       driver field-filter))))

;;; +----------------------------------------------------------------------------------------------------------------+
;;; |                                          Parameter Binding                                                      |
;;; +----------------------------------------------------------------------------------------------------------------+

;; Set session timezone so StarRocks interprets timezone-naive datetime values correctly.
(defmethod sql-jdbc.execute/set-timezone-sql :starrocks [_]
  "SET time_zone = %s;")

;; StarRocks has no TIMESTAMP WITH TIMEZONE type — its datetime/timestamp are timezone-naive.
;; The default set-parameter sends OffsetDateTime via .setObject(ps, i, val, TIMESTAMP_WITH_TIMEZONE)
;; which the MariaDB JDBC driver serializes in a format StarRocks rejects:
;;   "Value cannot be cast to timestamp: 2026-02-11 00:00:00.000000"
;;
;; Fix: convert OffsetDateTime -> LocalDateTime in the report timezone, then redispatch.
;; The default handler for LocalDateTime uses Types/TIMESTAMP which MariaDB sends as a simple
;; "2026-02-11 00:00:00" string that StarRocks accepts.

(defmethod sql-jdbc.execute/set-parameter [:starrocks OffsetDateTime]
  [driver ^java.sql.PreparedStatement ps ^Integer i t]
  (let [zone   (t/zone-id (driver-api/results-timezone-id))
        offset (.. zone getRules (getOffset (t/instant t)))
        ldt    (t/local-date-time (t/with-offset-same-instant t offset))]
    (log/debugf "StarRocks set-parameter [%d] OffsetDateTime %s -> LocalDateTime %s (zone: %s)" i t ldt zone)
    (sql-jdbc.execute/set-parameter driver ps i ldt)))

(defmethod sql-jdbc.execute/set-parameter [:starrocks ZonedDateTime]
  [driver ps i t]
  (sql-jdbc.execute/set-parameter driver ps i (t/offset-date-time t)))

(defmethod sql-jdbc.execute/set-parameter [:starrocks OffsetTime]
  [driver ps i t]
  (sql-jdbc.execute/set-parameter driver ps i
    (t/local-time (t/with-offset-same-instant t (t/zone-offset 0)))))

;;; +----------------------------------------------------------------------------------------------------------------+
;;; |                                          Result Reading                                                         |
;;; +----------------------------------------------------------------------------------------------------------------+

;; Override how result columns are read from the JDBC ResultSet.
;; Some external catalogs (e.g. Aliyun SLS) report columns as TIMESTAMP/DATETIME in JDBC
;; metadata but the actual wire value is a bare integer (unix epoch seconds). The MariaDB
;; JDBC driver's typed getObject(i, LocalDateTime.class) cannot parse these, producing:
;;   "1 cannot be parse as LocalDateTime. time must have yyyy-MM-dd HH:mm:ss[.S] format"
;;
;; Strategy: try the typed read first; on failure read the raw Object and convert.

(defn- read-column-as-local-date-time
  "Build a thunk that reads column `i` from `rs` as a LocalDateTime, falling back to raw
   Object conversion when the MariaDB driver's typed read fails."
  ^clojure.lang.IFn [^ResultSet rs ^Integer i]
  (fn read-timestamp []
    (try
      (.getObject rs i LocalDateTime)
      (catch Throwable _
        (when-let [v (.getObject rs i)]
          (condp instance? v
            LocalDateTime  v
            java.sql.Timestamp (.toLocalDateTime ^java.sql.Timestamp v)
            Number         (LocalDateTime/ofInstant
                            (Instant/ofEpochSecond (.longValue ^Number v))
                            ZoneOffset/UTC)
            String         (try
                             (LocalDateTime/parse ^String v)
                             (catch Throwable _
                               v))
            v))))))

(defmethod sql-jdbc.execute/read-column-thunk [:starrocks Types/TIMESTAMP]
  [_driver ^ResultSet rs ^ResultSetMetaData _rsmeta ^Integer i]
  (read-column-as-local-date-time rs i))

(defmethod sql-jdbc.execute/read-column-thunk [:starrocks Types/TIMESTAMP_WITH_TIMEZONE]
  [_driver ^ResultSet rs ^ResultSetMetaData _rsmeta ^Integer i]
  (read-column-as-local-date-time rs i))

(defmethod sql-jdbc.execute/read-column-thunk [:starrocks Types/DATE]
  [_driver ^ResultSet rs ^ResultSetMetaData _rsmeta ^Integer i]
  (fn read-date []
    (try
      (.getObject rs i LocalDate)
      (catch Throwable _
        (when-let [v (.getObject rs i)]
          (condp instance? v
            LocalDate      v
            java.sql.Date  (.toLocalDate ^java.sql.Date v)
            Number         (.toLocalDate
                            (LocalDateTime/ofInstant
                              (Instant/ofEpochSecond (.longValue ^Number v))
                              ZoneOffset/UTC))
            String         (try
                             (LocalDate/parse ^String v)
                             (catch Throwable _
                               v))
            v))))))

(defmethod sql-jdbc.execute/read-column-thunk [:starrocks Types/TIME]
  [_driver ^ResultSet rs ^ResultSetMetaData _rsmeta ^Integer i]
  (fn read-time []
    (try
      (.getObject rs i LocalTime)
      (catch Throwable _
        (when-let [v (.getObject rs i)]
          (condp instance? v
            LocalTime      v
            java.sql.Time  (.toLocalTime ^java.sql.Time v)
            String         (try
                             (LocalTime/parse ^String v)
                             (catch Throwable _
                               v))
            v))))))