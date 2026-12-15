CREATE DATABASE IF NOT EXISTS medallion_warehouse;

CREATE TABLE IF NOT EXISTS medallion_warehouse.bronze_market_candles
(
    symbol LowCardinality(String),
    `interval` LowCardinality(String),
    open_time DateTime64(3, 'UTC') CODEC(DoubleDelta, ZSTD(1)),
    close_time DateTime64(3, 'UTC') CODEC(DoubleDelta, ZSTD(1)),
    open_price Float64,
    high_price Float64,
    low_price Float64,
    close_price Float64,
    volume Float64,
    number_of_trades UInt32 CODEC(T64, ZSTD(1)),
    is_final UInt8,
    source LowCardinality(String),
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3) CODEC(DoubleDelta, ZSTD(1))
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(open_time)
ORDER BY (symbol, `interval`, open_time, source);