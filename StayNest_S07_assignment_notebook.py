# Databricks notebook source
# MAGIC %md
# MAGIC # StayNest - Session 7 Assignment (Delta Lake & Lakehouse)
# MAGIC Work through the 8 tasks in order. Read the Assignment Questions PDF for the full
# MAGIC detail and acceptance criteria. Fill each `# TODO` cell, run it, and keep the output
# MAGIC visible. Runs on Databricks Free Edition (serverless).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Section 0 - Setup (already done for you)
# MAGIC Upload `bookings.csv`, `hotels.csv`, `bookings_updates.csv` to a Volume, set `BASE`,
# MAGIC `CATALOG`, `SCHEMA`, and run this cell. Expect 12000 / 200 / 200.

# COMMAND ----------

BASE    = "/Volumes/workspace/default/staynest"
CATALOG = "workspace"
SCHEMA  = "default"
FQN = lambda name: f"{CATALOG}.{SCHEMA}.{name}"

read_csv = lambda name: (spark.read
    .option("header", True).option("inferSchema", True)
    .csv(f"{BASE}/{name}.csv"))

bookings_df = read_csv("bookings")
hotels_df   = read_csv("hotels")
updates_df  = read_csv("bookings_updates")

print(f"bookings: {bookings_df.count()}, hotels: {hotels_df.count()}, "
      f"updates: {updates_df.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 1 - Read the plan and force a broadcast join
# MAGIC Join bookings to hotels and call `.explain()` to see the plan. Then force a
# MAGIC broadcast join with `broadcast(hotels_df)` and `.explain()` again. In a comment,
# MAGIC say which join each plan used and why broadcast avoids a shuffle.
# MAGIC (Tip: hotels also has a `city` column, so `hotels_df.drop("city")` before joining.)

# COMMAND ----------

from pyspark.sql.functions import broadcast

# Drop hotel city to avoid duplicate column
hotels_clean = hotels_df.drop("city")

# 1. Normal join
normal_join = bookings_df.join(hotels_clean, "hotel_id")
normal_join.explain(True)

# 2. Broadcast join
broadcast_join = bookings_df.join(broadcast(hotels_clean), "hotel_id")
broadcast_join.explain(True)

# Comment: The normal join and the broadcast‑hint join both used a BroadcastHashJoin. Spark/Photon automatically chose broadcast even for the plain join because the hotels table is very small (≈200 rows), so it fits under the auto‑broadcast threshold. A broadcast join avoids a shuffle because the small table is sent to every executor, letting each executor perform the hash join locally without redistributing data.


# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 2 - Create a Delta table, then read its history
# MAGIC Write `bookings_df` as a managed Delta table with `saveAsTable`. Then create some
# MAGIC history: run an `UPDATE` (set pending to completed) and a `DELETE` (remove
# MAGIC cancelled). Show `DESCRIBE HISTORY` and point out the versioned commits.

# COMMAND ----------

# Write bookings_df as a managed Delta table
bookings_df.write \
    .mode("overwrite") \
    .format("delta") \
    .saveAsTable("workspace.default.bookings_delta")

# UPDATE: set pending → completed
spark.sql("""
    UPDATE workspace.default.bookings_delta
    SET status = 'completed'
    WHERE status = 'pending'
""")

# DELETE: remove cancelled
spark.sql("""
    DELETE FROM workspace.default.bookings_delta
    WHERE status = 'cancelled'
""")

# Show history
spark.sql("DESCRIBE HISTORY workspace.default.bookings_delta").show(truncate=False)

# Comment: The Delta table history shows three versioned commits: Version 0 is the initial WRITE from saveAsTable, version 1 is the UPDATE changing pending → completed, and version 2 is the DELETE removing cancelled rows. Each action is stored as a separate Delta commit, allowing full time‑travel and rollback.


# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 3 - Time travel and RESTORE
# MAGIC Read the table as it was at **version 0** (before your UPDATE and DELETE) and show
# MAGIC its count. Then `RESTORE` the table to version 0 and confirm the count is back.
# MAGIC Show that RESTORE appears as a new commit in the history.

# COMMAND ----------

# 1. Read the table as it was at version 0
version0_df = spark.read \
    .format("delta") \
    .option("versionAsOf", 0) \
    .table("workspace.default.bookings_delta")

print("Count at version 0:", version0_df.count())

# 2. Current count (after UPDATE + DELETE)
current_df = spark.table("workspace.default.bookings_delta")
print("Current count:", current_df.count())

# 3. RESTORE the table back to version 0
spark.sql("""
    RESTORE TABLE workspace.default.bookings_delta
    TO VERSION AS OF 0
""")

# 4. Confirm count is restored
restored_df = spark.table("workspace.default.bookings_delta")
print("Count after RESTORE:", restored_df.count())

# 5. Show history again — RESTORE appears as a new commit
spark.sql("DESCRIBE HISTORY workspace.default.bookings_delta").show(truncate=False)



# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 4 - OPTIMIZE and ZORDER
# MAGIC Run `OPTIMIZE` on your Delta table to compact files. Then run
# MAGIC `OPTIMIZE ... ZORDER BY (city)`. In a comment, say what OPTIMIZE does and why
# MAGIC `city` is a good ZORDER column but `status` would not be.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Compact small Delta files
# MAGIC OPTIMIZE workspace.default.bookings_delta;
# MAGIC
# MAGIC -- ZORDER by city for faster city-based filtering
# MAGIC OPTIMIZE workspace.default.bookings_delta
# MAGIC ZORDER BY (city);
# MAGIC
# MAGIC -- Comment: OPTIMIZE compacts many small Delta files into larger ones, reducing the number of files Spark must scan and improving read performance. ZORDER BY (city) is effective because city has high cardinality, so clustering similar city values speeds up city-based filters. Status has only three values, so ZORDER would not provide any benefit.
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 5 - Bronze: land the raw data
# MAGIC Write the raw bookings to a `bronze_bookings` Delta table, keeping every row and
# MAGIC adding an `ingested_at` timestamp column.

# COMMAND ----------

from pyspark.sql.functions import current_timestamp

bronze_df = bookings_df.withColumn("ingested_at", current_timestamp())

bronze_df.write \
    .mode("overwrite") \
    .format("delta") \
    .saveAsTable("workspace.default.bronze_bookings")
spark.table("workspace.default.bronze_bookings").count()
spark.table("workspace.default.bronze_bookings").show(5, truncate=False)



# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 6 - Silver: clean and conform
# MAGIC Build `silver_bookings` from bronze: keep only completed bookings and join the
# MAGIC hotel dimension to add `category`, `star_rating`, and the hotel name. Drop the
# MAGIC duplicate `city` from the hotel side so the join has a single `city`.

# COMMAND ----------

from pyspark.sql.functions import col

# Load bronze
bronze = spark.table("workspace.default.bronze_bookings")

# Filter completed + join hotel dimension
silver_df = (
    bronze.filter(col("status") == "completed")
          .join(hotels_df.drop("city"), "hotel_id")   # drop hotel city to avoid duplicate
)

# Write silver table
silver_df.write \
    .mode("overwrite") \
    .format("delta") \
    .saveAsTable("workspace.default.silver_bookings")

spark.table("workspace.default.silver_bookings").show(5, truncate=False)
spark.table("workspace.default.silver_bookings").count()


# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 7 - Gold: business-ready aggregate
# MAGIC From silver, build a `gold_city_revenue` Delta table: bookings and total revenue
# MAGIC per city, ordered by revenue.

# COMMAND ----------

from pyspark.sql.functions import count, sum

silver = spark.table("workspace.default.silver_bookings")

gold_df = (
    silver.groupBy("city")
          .agg(
              count("*").alias("total_bookings"),
              sum("amount").alias("total_revenue")
          )
          .orderBy(col("total_revenue").desc())
)

gold_df.write \
    .mode("overwrite") \
    .format("delta") \
    .saveAsTable("workspace.default.gold_city_revenue")

spark.table("workspace.default.gold_city_revenue").show(truncate=False)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 8 - Incremental load with MERGE
# MAGIC You have today's batch in `updates_df` (150 changed bookings + 50 new ones).
# MAGIC `MERGE` it into your Delta table: update matched booking_ids, insert new ones, in
# MAGIC one command. Report the row count before and after (it should grow by the 50 new).

# COMMAND ----------

from pyspark.sql.functions import current_timestamp

# 1. Count before MERGE
before_count = spark.table("workspace.default.silver_bookings").count()
print("Before MERGE:", before_count)

# 2. Prepare updates: add ingested_at + join hotel dimension
updates_fixed = (
    updates_df
        .withColumn("ingested_at", current_timestamp())
        .join(hotels_df.drop("city"), "hotel_id")   # drop hotel city to avoid duplicates
)

# 3. Register as temp view
updates_fixed.createOrReplaceTempView("updates_batch")

# 4. MERGE
spark.sql("""
    MERGE INTO workspace.default.silver_bookings AS target
    USING updates_batch AS source
    ON target.booking_id = source.booking_id
    WHEN MATCHED THEN
      UPDATE SET *
    WHEN NOT MATCHED THEN
      INSERT *
""")

# 5. Count after MERGE
after_count = spark.table("workspace.default.silver_bookings").count()
print("After MERGE:", after_count)
print("Rows added:", after_count - before_count)
