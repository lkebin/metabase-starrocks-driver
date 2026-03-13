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
   [metabase.driver :as driver]
   [metabase.driver-api.core :as driver-api]
   [metabase.driver.sql-jdbc.connection :as sql-jdbc.conn]
   [metabase.driver.sql-jdbc.execute :as sql-jdbc.execute]
   [metabase.driver.sql-jdbc.sync :as sql-jdbc.sync]
   [metabase.driver.sql.query-processor :as sql.qp]
   [metabase.util.honey-sql-2 :as h2x]
   [metabase.util.log :as log])
  (:import
   (java.sql
    Connection
    ResultSet
    Connection
    ResultSet
    SQLFeatureNotSupportedException
    Statement)))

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

;; Override identifier generation to remove database qualification
;; This prevents queries like:  SELECT flow.user. id FROM flow.user
;; And generates instead: SELECT user.id FROM user
(defmethod sql.qp/->honeysql [:starrocks :field]
  [driver [_ id-or-name {::sql.qp/keys [forced-alias] :as options} :as field-clause]]
  ;; Get the default HoneySQL identifier from the parent implementation
  (let [parent-honeysql ((get-method sql.qp/->honeysql [:sql :field]) driver field-clause)]
    ;; If it's an identifier with components (database.table.column)
    (if (and (h2x/identifier? parent-honeysql)
             (> (count (:components parent-honeysql)) 2))
      ;; Remove the first component (database name), keep only table. column
      (h2x/identifier :field
                      (-> (:components parent-honeysql)
                          rest  ; Remove first component (database)
                          vec))
      ;; Otherwise return as-is
      parent-honeysql)))

;; Also handle table identifiers to remove database qualification
(defmethod sql.qp/->honeysql [:starrocks :table-name]
  [driver [_ id-or-name {::sql.qp/keys [source-table] :as options}]]
  (let [parent-honeysql ((get-method sql.qp/->honeysql [:sql :table-name]) driver [nil id-or-name options])]
    ;; If it's an identifier with database.table format
    (if (and (h2x/identifier? parent-honeysql)
             (> (count (:components parent-honeysql)) 1))
      ;; Keep only the table name (last component)
      (h2x/identifier :table
                      (-> (:components parent-honeysql)
                          last
                          vector))
      parent-honeysql)))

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
        ;; 如果你希望完全不使用 setMaxRows，可以不再取 max-rows；保留也行但不会用它
        _max-rows (driver-api/determine-query-max-rows outer-query)]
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