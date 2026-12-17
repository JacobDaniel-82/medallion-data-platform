-- Applies the 'tiered' storage policy and the 6-month TTL to an EXISTING bronze table.
-- Needs: the 'coldtier' bucket in MinIO and clickhouse/config/storage.xml mounted (see README).
-- Not in clickhouse/init/ because CI has no MinIO.
-- Note: the MODIFY SETTING line was not run as written. The live table was created with the policy from the start.
ALTER TABLE medallion_warehouse.bronze_market_candles MODIFY SETTING storage_policy = 'tiered';
ALTER TABLE medallion_warehouse.bronze_market_candles MODIFY TTL toDate(open_time) + INTERVAL 6 MONTH TO VOLUME 'cold';