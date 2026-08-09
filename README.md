# Bookings Lakehouse Pipeline

This project was completed in a Databricks notebook, using Delta Lake, Spark SQL,
Unity Catalog, and Unity Catalog Volumes. All outputs were generated directly
inside Databricks.

## 1. Bronze Layer (Raw Landing)
- Ingest raw `bookings_df` exactly as-is.
- Add `ingested_at` timestamp.
- Store as `bronze_bookings` Delta table.

## 2. Silver Layer (Clean & Conform)
- Filter to `status = 'completed'`.
- Join with hotel dimension to add:
  - hotel_name
  - category
  - star_rating
- Drop duplicate `city` from hotel dimension.
- Store as `silver_bookings`.

## 3. Gold Layer (Business Aggregates)
- Group Silver by `city`.
- Compute:
  - total_bookings
  - total_revenue
- Order by revenue descending.
- Store as `gold_city_revenue`.

## 4. Incremental Load (MERGE)
- Daily batch contains:
  - 150 updated bookings
  - 50 new bookings
- Add `ingested_at` and join hotel dimension so schemas match Silver.
- MERGE into `silver_bookings`:
  - Update matched booking_ids
  - Insert new booking_ids
- Row count increases by 50.

## 5. Delta Lake Features Used
- Versioned history (`DESCRIBE HISTORY`)
- Time travel (`versionAsOf`)
- RESTORE to earlier versions
- OPTIMIZE + ZORDER (city)
- MERGE for incremental upserts

## 6. Why ZORDER(city)?
- `city` has high cardinality → clustering improves filtering.
- `status` has only 3 values → ZORDER provides no benefit.

---

### Contributor
**Ashish Rijal**
