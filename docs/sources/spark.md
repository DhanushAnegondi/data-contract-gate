# Source cards: Spark 4.x (R4)
Fetched 2026-12-14. Docs version: Spark 4.3.0 (spark.apache.org/docs/latest). Quotes byte-verified by curl unless noted.

### sp-1 Docker image and Java
claim: apache/spark 4.3.0 tags; default `4.3.0` / `latest` is Scala 2.13, Java 21, Python 3; Java 17 and 25 variants exist.
url: https://github.com/apache/spark-docker (versions.json); Spark docs link: https://spark.apache.org/docs/latest/running-on-kubernetes.html
version: 4.3.0
fetched: 2026-12-14
quote: "4.3.0/scala2.13-java21-python3-ubuntu" tags "4.3.0-java21-python3", "4.3.0-python3", "4.3.0", "python3", "latest"; java17: "4.3.0-java17"; java25: "4.3.0-java25"
quote2: "Spark runs on Java 17/21/25, Scala 2.13, Python 3.11+, and R 4.0+ (Deprecated)." (spark.apache.org/docs/latest/)
note: github.com/apache/spark-docker is not on the skill allowlist; it is the Apache project's own repo and the README says "Apache Spark Official Dockerfiles". Docs page quote: "You can also use the [Apache Spark Docker images](https://hub.docker.com/r/apache/spark) (such as `apache/spark:<version>`) directly." Docker Hub page rendered only a 3.5.10 tag to the fetcher.

### sp-2 read Parquet
claim: spark.read.parquet reads Parquet and keeps the schema.
url: https://spark.apache.org/docs/latest/sql-data-sources-parquet.html
version: 4.3.0
fetched: 2026-12-14
quote: "Spark SQL provides support for both reading and writing Parquet files that automatically preserves the schema of the original data."
note: Page example `parquetFile = spark.read.parquet("people.parquet")` (WebFetch extract).

### sp-3 JDBC write and truncate
claim: DataFrame.write.format("jdbc") with url/dbtable/user/password writes to PostgreSQL; truncate applies only with overwrite and avoids drop/recreate; driver jar must be on the Spark classpath.
url: https://spark.apache.org/docs/latest/sql-data-sources-jdbc.html
version: 4.3.0
fetched: 2026-12-14
quote: "When `SaveMode.Overwrite` is enabled, this option causes Spark to truncate an existing table instead of dropping and recreating it."
quote2: "include the JDBC driver for your particular database on the spark classpath"
note: JDBC page uses `--driver-class-path postgresql-9.4.1207.jar --jars ...`; "However, it will not work in some cases, such as when the new data has a different schema." (WebFetch extract).

### sp-4 --packages
claim: --packages takes comma-delimited Maven coordinates.
url: https://spark.apache.org/docs/latest/submitting-applications.html
version: 4.3.0
fetched: 2026-12-14
quote: "Users may also include any other dependencies by supplying a comma-delimited list of Maven coordinates with `--packages`."
note (WebFetch extract). UNSUPPORTED: the specific coordinate `org.postgresql:postgresql:<ver>`; the Spark docs name no PostgreSQL driver version. Version must come from jdbc.postgresql.org (not on allowlist).

### sp-5 save modes
claim: overwrite deletes existing data first; modes are not atomic and take no locks.
url: https://spark.apache.org/docs/latest/sql-data-sources-load-save-functions.html#save-modes
version: 4.3.0
fetched: 2026-12-14
quote: "these save modes do not utilize any locking and are not atomic. Additionally, when performing an Overwrite, the data will be deleted before writing out the new data."
quote2: "SaveMode.Append "append" When saving a DataFrame to a data source, if data/table already exists, contents of the DataFrame are expected to be appended to existing data."

### sp-6 session time zone
claim: spark.sql.session.timeZone defaults to the local timezone; accepts region IDs or offsets; UTC and Z accepted.
url: https://spark.apache.org/docs/latest/configuration.html
version: 4.3.0 (since 2.2.0)
fetched: 2026-12-14
quote: "The ID of session local timezone in the format of either region-based zone IDs or zone offsets."
quote2: "Also 'UTC' and 'Z' are supported as aliases of '+00:00'."
default: "(value of local timezone)" (WebFetch extract, row read from page).

### sp-7 UNSUPPORTED: countDistinct is exact
UNSUPPORTED: pages checked: spark.apache.org/docs/latest/api/sql/index.html (lists `count_distinct` and `approx_count_distinct`, no text found saying "exact"), api/python/.../pyspark.sql.functions.count_distinct.html (description past the fetch window), countDistinct.html (404 in Spark 4.3.0 docs, the Python name is count_distinct). Do not state "exact" from the docs; `approx_` naming only implies it.
