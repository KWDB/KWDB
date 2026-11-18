-- FILL result-set extension regression coverage.
-- The fixture and expected behaviors follow KWDB202608271377.
-- Scope: SQL-visible contracts; processor resource/cancellation/protocol cases
-- belong to the focused Go tests. This file does not claim cluster coverage.
-- Coverage: detail / grouped / gapfill, six strategies, independent candidates,
-- predicate binding, numeric/type boundaries, query restrictions, plan reuse,
-- and source-data immutability. Every multi-row query has a total ORDER BY.
-- FILL-01..12 below refer to the invariants in the local feature specification.
-- EXPECT SQLSTATE comments document intentional failures; successful cases
-- must never acquire an ERROR entry when refreshing the regression master.

-- 01. Shared fixture: composite primary tags and missing timestamps.

DROP DATABASE IF EXISTS ts_fill_extension_test CASCADE;
CREATE TS DATABASE ts_fill_extension_test;
USE ts_fill_extension_test;
SET timezone = 'UTC';

CREATE TABLE metric_ts (
    k_timestamp TIMESTAMPTZ NOT NULL,
    temperature FLOAT8,
    humidity FLOAT8,
    status BOOL
) TAGS (
    plant_id VARCHAR(8) NOT NULL,
    device_id VARCHAR(8) NOT NULL,
    region VARCHAR(16)
) PRIMARY TAGS (plant_id, device_id);

INSERT INTO metric_ts VALUES
('2025-11-26 13:39:00+00:00', 90.0, 35.1, true, '1002', '101', 'Tianjin'),
('2025-11-26 13:40:00+00:00', NULL, 35.1, true, '1002', '101', 'Tianjin'),
('2025-11-26 13:42:00+00:00', 90.1, 35.1, true, '1002', '101', 'Tianjin'),
('2025-11-26 13:43:00+00:00', NULL, NULL, true, '1002', '101', 'Tianjin'),
('2025-11-26 13:44:00+00:00', NULL, NULL, true, '1002', '101', 'Tianjin'),
('2025-11-26 13:45:00+00:00', 90.2, 35.2, true, '1002', '101', 'Tianjin'),
('2025-11-26 13:39:00+00:00', 50.0, 60.0, false, '1002', '102', 'Tianjin'),
('2025-11-26 13:40:00+00:00', NULL, 60.0, false, '1002', '102', 'Tianjin'),
('2025-11-26 13:42:00+00:00', 51.0, 61.0, false, '1002', '102', 'Tianjin'),
('2025-11-26 13:45:00+00:00', 52.0, 62.0, false, '1002', '102', 'Tianjin'),
('2025-11-26 13:39:00+00:00', 10.0, 20.0, false, '1003', '101', 'Tangshan'),
('2025-11-26 13:40:00+00:00', NULL, 20.0, false, '1003', '101', 'Tangshan'),
('2025-11-26 13:42:00+00:00', 11.0, 21.0, false, '1003', '101', 'Tangshan'),
('2025-11-26 13:45:00+00:00', 12.0, 22.0, false, '1003', '101', 'Tangshan');

-- Bounded detail input: the candidate before the WHERE range must not leak in.
SELECT k_timestamp, region, temperature, status
FROM metric_ts
WHERE k_timestamp >= '2025-11-26 13:40:00+00:00'
  AND k_timestamp <= '2025-11-26 13:44:00+00:00'
  AND plant_id = '1002' AND device_id = '101'
FILL(PREVIOUS)
ORDER BY k_timestamp;

-- Unbounded detail input and hidden primary-tag projection.
SELECT k_timestamp, region, temperature, status
FROM metric_ts
WHERE plant_id = '1002' AND device_id = '101'
FILL(PREVIOUS)
ORDER BY k_timestamp;

-- Composite primary-tag IN filters keep each observed measurement isolated.
SELECT plant_id, device_id, k_timestamp, temperature
FROM metric_ts
WHERE plant_id IN ('1002', '1003') AND device_id IN ('101', '102')
  AND k_timestamp >= '2025-11-26 13:39:00+00:00'
  AND k_timestamp <= '2025-11-26 13:40:00+00:00'
FILL(PREVIOUS)
ORDER BY plant_id, device_id, k_timestamp;

SELECT plant_id, device_id, k_timestamp, temperature
FROM metric_ts
WHERE plant_id IN ('1002', '1003') AND device_id IN ('101', '102')
FILL(PREVIOUS)
ORDER BY plant_id, device_id, k_timestamp;

-- A one-minute distance is inclusive; filled rows never become new candidates.
SELECT k_timestamp, temperature
FROM metric_ts
WHERE plant_id = '1002' AND device_id = '101'
FILL(PREVIOUS, 60000)
ORDER BY k_timestamp;

SELECT k_timestamp, temperature
FROM metric_ts
WHERE plant_id = '1002' AND device_id = '101'
FILL(PREVIOUS, 0)
ORDER BY k_timestamp;

-- 02. All six strategies, per-column NULL handling, and constant compatibility.
CREATE TABLE strategy_ts (
    k_timestamp TIMESTAMPTZ NOT NULL,
    iv INT8,
    fv FLOAT8,
    flag BOOL,
    note VARCHAR(4)
) TAGS (device_id VARCHAR(8) NOT NULL) PRIMARY TAGS (device_id);

INSERT INTO strategy_ts VALUES
('2025-11-26 13:00:00+00:00', 0, 0.0, false, 'A', 's1'),
('2025-11-26 13:01:00+00:00', NULL, NULL, NULL, NULL, 's1'),
('2025-11-26 13:01:30+00:00', NULL, NULL, NULL, NULL, 's1'),
('2025-11-26 13:02:00+00:00', NULL, NULL, NULL, NULL, 's1'),
('2025-11-26 13:03:00+00:00', 10, 1.0, true, 'B', 's1'),
('2025-11-26 14:00:00+00:00', 1, 1.0, true, '', 's2'),
('2025-11-26 14:01:00+00:00', NULL, NULL, NULL, NULL, 's2');

SELECT k_timestamp, iv, fv, flag, note FROM strategy_ts
WHERE device_id = 's1' FILL(EXACT) ORDER BY k_timestamp;
SELECT k_timestamp, iv, fv, flag, note FROM strategy_ts
WHERE device_id = 's1' FILL(PREVIOUS) ORDER BY k_timestamp;
SELECT k_timestamp, iv, fv, flag, note FROM strategy_ts
WHERE device_id = 's1' FILL(NEXT) ORDER BY k_timestamp;
SELECT k_timestamp, iv, fv, flag, note FROM strategy_ts
WHERE device_id = 's1' FILL(CLOSER) ORDER BY k_timestamp;
SELECT k_timestamp, iv, fv, flag, note FROM strategy_ts
WHERE device_id = 's1' FILL(LINEAR) ORDER BY k_timestamp;
SELECT k_timestamp, iv, fv, flag, note FROM strategy_ts
WHERE device_id = 's1' FILL(CONSTANT, 7) ORDER BY k_timestamp;

-- Empty strings, false, and zero are non-NULL values and must be preserved.
SELECT k_timestamp, iv, fv, flag, note FROM strategy_ts
WHERE device_id = 's2' FILL(CONSTANT, 7) ORDER BY k_timestamp;

-- 03. Exercise the SQL data families covered by the legacy ts_fill.sql matrix.
CREATE TABLE typed_fill_ts (
    k_timestamp TIMESTAMPTZ NOT NULL,
    bool_value BOOL,
    int2_value INT2,
    int4_value INT4,
    int8_value INT8,
    float4_value FLOAT4,
    float8_value FLOAT8,
    char_value CHAR(4),
    nchar_value NCHAR(4),
    varchar_value VARCHAR(4),
    nvarchar_value NVARCHAR(4),
    varbytes_value VARBYTES(4)
) TAGS (device_id VARCHAR(8) NOT NULL) PRIMARY TAGS (device_id);

INSERT INTO typed_fill_ts VALUES
('2025-11-26 16:00:00+00:00', false, -2, -4, -8, -1.5, -3.5,
 'A', '甲', 'ab', '云', 'a1', 'typed'),
('2025-11-26 16:01:00+00:00', false, 0, NULL, NULL, NULL, NULL,
 NULL, NULL, NULL, NULL, NULL, 'typed'),
('2025-11-26 16:02:00+00:00', NULL, NULL, NULL, NULL, NULL, NULL,
 NULL, NULL, NULL, NULL, NULL, 'typed'),
('2025-11-26 16:03:00+00:00', true, 2, 4, 8, 1.5, 3.5,
 'Z', '乙', 'cd', '雨', 'b2', 'typed');

-- Copying strategies cover bool, all integer widths, both float widths,
-- fixed and varying character types, and VARBYTES.
SELECT k_timestamp, bool_value, int2_value, int4_value, int8_value,
       float4_value, float8_value, char_value, nchar_value,
       varchar_value, nvarchar_value, varbytes_value
FROM typed_fill_ts WHERE device_id = 'typed'
FILL(EXACT) ORDER BY k_timestamp;
SELECT k_timestamp, bool_value, int2_value, int4_value, int8_value,
       float4_value, float8_value, char_value, nchar_value,
       varchar_value, nvarchar_value, varbytes_value
FROM typed_fill_ts WHERE device_id = 'typed'
FILL(PREVIOUS) ORDER BY k_timestamp;
SELECT k_timestamp, bool_value, int2_value, int4_value, int8_value,
       float4_value, float8_value, char_value, nchar_value,
       varchar_value, nvarchar_value, varbytes_value
FROM typed_fill_ts WHERE device_id = 'typed'
FILL(NEXT) ORDER BY k_timestamp;
SELECT k_timestamp, bool_value, int2_value, int4_value, int8_value,
       float4_value, float8_value, char_value, nchar_value,
       varchar_value, nvarchar_value, varbytes_value
FROM typed_fill_ts WHERE device_id = 'typed'
FILL(CLOSER) ORDER BY k_timestamp;
SELECT k_timestamp, bool_value, int2_value, int4_value, int8_value,
       float4_value, float8_value, char_value, nchar_value,
       varchar_value, nvarchar_value, varbytes_value
FROM typed_fill_ts WHERE device_id = 'typed'
FILL(LINEAR) ORDER BY k_timestamp;

-- CONSTANT conversion is type-specific; unsupported targets stay NULL.
SELECT k_timestamp, bool_value, int2_value, int4_value, int8_value,
       float4_value, float8_value
FROM typed_fill_ts WHERE device_id = 'typed'
FILL(CONSTANT, 7) ORDER BY k_timestamp;
SELECT k_timestamp, bool_value, int2_value, int4_value, int8_value,
       float4_value, float8_value
FROM typed_fill_ts WHERE device_id = 'typed'
FILL(CONSTANT, true) ORDER BY k_timestamp;
SELECT k_timestamp, char_value, nchar_value, varchar_value, nvarchar_value
FROM typed_fill_ts WHERE device_id = 'typed'
FILL(CONSTANT, 'WXYZ') ORDER BY k_timestamp;
SELECT k_timestamp, char_value, nchar_value, varchar_value, nvarchar_value
FROM typed_fill_ts WHERE device_id = 'typed'
FILL(CONSTANT, 'ABCDE') ORDER BY k_timestamp;
SELECT k_timestamp, char_value, nchar_value, varchar_value, nvarchar_value
FROM typed_fill_ts WHERE device_id = 'typed'
FILL(CONSTANT, '测测测') ORDER BY k_timestamp;
SELECT k_timestamp, varbytes_value FROM typed_fill_ts
WHERE device_id = 'typed'
FILL(CONSTANT, CAST('xy' AS VARBYTES)) ORDER BY k_timestamp;
-- A single LINEAR range limits the previous side; the next side stays unbounded.
SELECT k_timestamp, int4_value, float4_value
FROM typed_fill_ts WHERE device_id = 'typed'
FILL(LINEAR, 60000) ORDER BY k_timestamp;

-- Aggregated numeric results also use FILL after GROUP BY.
SELECT k_timestamp, device_id,
       avg(int2_value) AS avg_int2,
       avg(int4_value) AS avg_int4,
       avg(int8_value) AS avg_int8,
       avg(float4_value) AS avg_float4,
       avg(float8_value) AS avg_float8,
       count(*) AS row_count
FROM typed_fill_ts
GROUP BY k_timestamp, device_id
FILL(PREVIOUS)
ORDER BY device_id, k_timestamp;
SELECT k_timestamp,
       avg(int4_value) AS avg_int4,
       avg(float4_value) AS avg_float4,
       avg(float8_value) AS avg_float8
FROM typed_fill_ts
GROUP BY k_timestamp, device_id
FILL(LINEAR)
ORDER BY device_id, k_timestamp;

-- 04. Integer LINEAR uses one final truncation toward zero.
CREATE TABLE integer_linear_ts (
    k_timestamp TIMESTAMPTZ NOT NULL,
    value INT8
) TAGS (device_id VARCHAR(8) NOT NULL) PRIMARY TAGS (device_id);
INSERT INTO integer_linear_ts VALUES
('2025-11-26 14:59:00+00:00', NULL, 'i1'),
('2025-11-26 15:00:00+00:00', -1, 'i1'),
('2025-11-26 15:01:00+00:00', NULL, 'i1'),
('2025-11-26 15:03:00+00:00', 1, 'i1'),
('2025-11-26 15:04:00+00:00', NULL, 'i1');
SELECT k_timestamp, value FROM integer_linear_ts
WHERE device_id = 'i1' FILL(LINEAR) ORDER BY k_timestamp;

-- LINEAR does not extrapolate beyond either endpoint.
CREATE TABLE large_integer_linear_ts (
    k_timestamp TIMESTAMPTZ NOT NULL,
    value INT8
) TAGS (device_id VARCHAR(8) NOT NULL) PRIMARY TAGS (device_id);
INSERT INTO large_integer_linear_ts VALUES
('2025-11-26 17:00:00+00:00', 9007199254740993, 'large'),
('2025-11-26 17:01:00+00:00', NULL, 'large'),
('2025-11-26 17:02:00+00:00', 9007199254740994, 'large'),
('2025-11-26 17:00:00+00:00', -9223372036854775808, 'extreme'),
('2025-11-26 17:01:00+00:00', NULL, 'extreme'),
('2025-11-26 17:02:00+00:00', 9223372036854775807, 'extreme');
SELECT device_id, k_timestamp, value FROM large_integer_linear_ts
WHERE device_id IN ('large', 'extreme')
FILL(LINEAR) ORDER BY device_id, k_timestamp;

-- 05. Distance bounds are inclusive to the nanosecond; one nanosecond over fails.
CREATE TABLE distance_edge_ts (
    k_timestamp TIMESTAMPTZ(9) NOT NULL,
    value INT8
) TAGS (device_id VARCHAR(8) NOT NULL) PRIMARY TAGS (device_id);
INSERT INTO distance_edge_ts VALUES
('2025-11-26 17:10:00.000000000+00:00', 10, 'exact'),
('2025-11-26 17:10:00.001000000+00:00', NULL, 'exact'),
('2025-11-26 17:10:00.002000000+00:00', 40, 'exact'),
('2025-11-26 17:10:00.000000000+00:00', 10, 'over'),
('2025-11-26 17:10:00.001000001+00:00', NULL, 'over'),
('2025-11-26 17:10:00.002000000+00:00', 40, 'over');
SELECT device_id, k_timestamp, value FROM distance_edge_ts
WHERE device_id IN ('exact', 'over')
FILL(PREVIOUS, 1) ORDER BY k_timestamp DESC, device_id;
SELECT device_id, k_timestamp, value FROM distance_edge_ts
WHERE device_id IN ('exact', 'over')
FILL(NEXT, 1) ORDER BY device_id, k_timestamp;
SELECT device_id, k_timestamp, value FROM distance_edge_ts
WHERE device_id IN ('exact', 'over')
FILL(CLOSER, 1) ORDER BY device_id, k_timestamp;
SELECT device_id, k_timestamp, value FROM distance_edge_ts
WHERE device_id IN ('exact', 'over')
FILL(LINEAR, 1, 1) ORDER BY device_id, k_timestamp;

-- 06. Non-finite candidates: create them AFTER the storage scan.
-- The TS storage path can normalize non-finite INSERT values to zero. Finite
-- markers plus aggregate arguments exercise FILL with real NaN/+Inf/-Inf input
-- without confusing storage serialization with result-set filling.
CREATE TABLE nonfinite_fill_ts (
    k_timestamp TIMESTAMPTZ NOT NULL,
    marker INT8
) TAGS (device_id VARCHAR(8) NOT NULL) PRIMARY TAGS (device_id);
INSERT INTO nonfinite_fill_ts VALUES
('2025-11-26 18:00:00+00:00', 10, 'nan'),
('2025-11-26 18:01:00+00:00', 0, 'nan'),
('2025-11-26 18:02:00+00:00', NULL, 'nan'),
('2025-11-26 18:03:00+00:00', 40, 'nan'),
('2025-11-26 18:04:00+00:00', NULL, 'nan'),
('2025-11-26 18:00:00+00:00', 10, 'posinf'),
('2025-11-26 18:01:00+00:00', 0, 'posinf'),
('2025-11-26 18:02:00+00:00', NULL, 'posinf'),
('2025-11-26 18:03:00+00:00', 40, 'posinf'),
('2025-11-26 18:04:00+00:00', NULL, 'posinf'),
('2025-11-26 18:00:00+00:00', 10, 'neginf'),
('2025-11-26 18:01:00+00:00', 0, 'neginf'),
('2025-11-26 18:02:00+00:00', NULL, 'neginf'),
('2025-11-26 18:03:00+00:00', 40, 'neginf'),
('2025-11-26 18:04:00+00:00', NULL, 'neginf');

-- NaN/Infinity are non-NULL; LINEAR must not skip them for older finite values.
SELECT device_id, k_timestamp,
       sum(CASE WHEN marker = 0 AND device_id = 'nan' THEN 'NaN'::FLOAT8
                WHEN marker = 0 AND device_id = 'posinf' THEN 'Infinity'::FLOAT8
                WHEN marker = 0 AND device_id = 'neginf' THEN '-Infinity'::FLOAT8
                ELSE marker::FLOAT8 END) AS value
FROM nonfinite_fill_ts
GROUP BY device_id, k_timestamp
FILL(EXACT) ORDER BY device_id, k_timestamp;

-- NaN/Infinity are non-NULL; LINEAR must not skip them for older finite values.
SELECT device_id, k_timestamp,
       sum(CASE WHEN marker = 0 AND device_id = 'nan' THEN 'NaN'::FLOAT8
                WHEN marker = 0 AND device_id = 'posinf' THEN 'Infinity'::FLOAT8
                WHEN marker = 0 AND device_id = 'neginf' THEN '-Infinity'::FLOAT8
                ELSE marker::FLOAT8 END) AS value
FROM nonfinite_fill_ts
GROUP BY device_id, k_timestamp
FILL(PREVIOUS) ORDER BY device_id, k_timestamp;

-- NaN/Infinity are non-NULL; LINEAR must not skip them for older finite values.
SELECT device_id, k_timestamp,
       sum(CASE WHEN marker = 0 AND device_id = 'nan' THEN 'NaN'::FLOAT8
                WHEN marker = 0 AND device_id = 'posinf' THEN 'Infinity'::FLOAT8
                WHEN marker = 0 AND device_id = 'neginf' THEN '-Infinity'::FLOAT8
                ELSE marker::FLOAT8 END) AS value
FROM nonfinite_fill_ts
GROUP BY device_id, k_timestamp
FILL(NEXT) ORDER BY device_id, k_timestamp;

-- NaN/Infinity are non-NULL; LINEAR must not skip them for older finite values.
SELECT device_id, k_timestamp,
       sum(CASE WHEN marker = 0 AND device_id = 'nan' THEN 'NaN'::FLOAT8
                WHEN marker = 0 AND device_id = 'posinf' THEN 'Infinity'::FLOAT8
                WHEN marker = 0 AND device_id = 'neginf' THEN '-Infinity'::FLOAT8
                ELSE marker::FLOAT8 END) AS value
FROM nonfinite_fill_ts
GROUP BY device_id, k_timestamp
FILL(CLOSER) ORDER BY device_id, k_timestamp;

-- NaN/Infinity are non-NULL; LINEAR must not skip them for older finite values.
SELECT device_id, k_timestamp,
       sum(CASE WHEN marker = 0 AND device_id = 'nan' THEN 'NaN'::FLOAT8
                WHEN marker = 0 AND device_id = 'posinf' THEN 'Infinity'::FLOAT8
                WHEN marker = 0 AND device_id = 'neginf' THEN '-Infinity'::FLOAT8
                ELSE marker::FLOAT8 END) AS value
FROM nonfinite_fill_ts
GROUP BY device_id, k_timestamp
FILL(LINEAR) ORDER BY device_id, k_timestamp;

-- NaN/Infinity are non-NULL; LINEAR must not skip them for older finite values.
SELECT device_id, k_timestamp,
       sum(CASE WHEN marker = 0 AND device_id = 'nan' THEN 'NaN'::FLOAT8
                WHEN marker = 0 AND device_id = 'posinf' THEN 'Infinity'::FLOAT8
                WHEN marker = 0 AND device_id = 'neginf' THEN '-Infinity'::FLOAT8
                ELSE marker::FLOAT8 END) AS value
FROM nonfinite_fill_ts
GROUP BY device_id, k_timestamp
FILL(CONSTANT, 7) ORDER BY device_id, k_timestamp;

-- 07. Ordinary aggregation runs before FILL and does not add missing timestamps.
SELECT k_timestamp, plant_id, device_id,
       avg(temperature) AS avg_temperature
FROM metric_ts
GROUP BY k_timestamp, plant_id, device_id
FILL(PREVIOUS)
ORDER BY plant_id, device_id, k_timestamp;

-- The primary tags can be hidden from the projection while remaining grouped.
SELECT k_timestamp, avg(temperature) AS avg_temperature
FROM metric_ts
GROUP BY k_timestamp, plant_id, device_id
FILL(PREVIOUS)
ORDER BY k_timestamp, avg_temperature;

-- Ordinary time_bucket is only a grouping key: no time axis and no directional fill.
SELECT time_bucket(k_timestamp, '1m') AS bucket,
       plant_id, device_id, avg(temperature) AS avg_temperature
FROM metric_ts
GROUP BY 1, plant_id, device_id
FILL(PREVIOUS)
ORDER BY plant_id, device_id, bucket;

-- Aggregation without a time axis uses one row per complete primary tag.
SELECT plant_id, device_id,
       avg(temperature) AS avg_temperature,
       count(temperature) AS sample_count
FROM metric_ts
WHERE k_timestamp = '2025-11-26 13:40:00+00:00'
GROUP BY plant_id, device_id
FILL(CONSTANT, 7)
ORDER BY plant_id, device_id;

SELECT plant_id, device_id,
       avg(temperature) AS avg_temperature,
       count(temperature) AS sample_count
FROM metric_ts
WHERE k_timestamp = '2025-11-26 13:40:00+00:00'
GROUP BY plant_id, device_id
FILL(PREVIOUS)
ORDER BY plant_id, device_id;

-- 08. Gapfill creates missing buckets before FILL; absent measurements stay absent.
SELECT time_bucket_gapfill(k_timestamp, '1m') AS bucket,
       plant_id, device_id, avg(temperature) AS avg_temperature
FROM metric_ts
WHERE k_timestamp >= '2025-11-26 13:37:00+00:00'
  AND k_timestamp <= '2025-11-26 13:45:00+00:00'
  AND plant_id = '1002' AND device_id = '101'
GROUP BY 1, plant_id, device_id
FILL(PREVIOUS)
ORDER BY plant_id, device_id, bucket;

SELECT time_bucket_gapfill(k_timestamp, '1m') AS bucket,
       plant_id, device_id, avg(temperature) AS avg_temperature
FROM metric_ts
GROUP BY 1, plant_id, device_id
FILL(PREVIOUS)
ORDER BY plant_id, device_id, bucket;

-- 09. Non-NULL rows excluded by an ordinary tag/data filter cannot be candidates.
CREATE TABLE filtered_ts (
    k_timestamp TIMESTAMPTZ NOT NULL,
    value INT8,
    include_row BOOL
) TAGS (
    plant_id VARCHAR(8) NOT NULL,
    device_id VARCHAR(8) NOT NULL,
    region VARCHAR(16)
) PRIMARY TAGS (plant_id, device_id);
INSERT INTO filtered_ts VALUES
('2025-11-26 16:00:00+00:00', 10, true, 'p1', 'd1', 'north'),
('2025-11-26 16:01:00+00:00', 100, false, 'p1', 'd1', 'north'),
('2025-11-26 16:02:00+00:00', NULL, true, 'p1', 'd1', 'north'),
('2025-11-26 16:03:00+00:00', 200, true, 'p1', 'd1', 'south');
SELECT k_timestamp, value
FROM filtered_ts
WHERE plant_id = 'p1' AND device_id = 'd1'
  AND region = 'north' AND include_row = true
FILL(PREVIOUS)
ORDER BY k_timestamp;

-- Aggregation must precede FILL: AVG(10, NULL, 30) is 20, not 16.67.
CREATE TABLE agg_ts (
    k_timestamp TIMESTAMPTZ NOT NULL,
    value FLOAT8
) TAGS (device_id VARCHAR(8) NOT NULL) PRIMARY TAGS (device_id);
INSERT INTO agg_ts VALUES
('2025-11-26 13:39:05+00:00', 10, 'a1'),
('2025-11-26 13:39:20+00:00', NULL, 'a1'),
('2025-11-26 13:39:40+00:00', 30, 'a1'),
('2025-11-26 13:40:05+00:00', NULL, 'a1'),
('2025-11-26 13:42:05+00:00', 50, 'a1');
SELECT time_bucket_gapfill(k_timestamp, '1m') AS bucket,
       device_id, avg(value) AS avg_value
FROM agg_ts
WHERE device_id = 'a1'
GROUP BY 1, device_id
FILL(PREVIOUS)
ORDER BY bucket;
SELECT time_bucket(k_timestamp, '1m') AS bucket,
       device_id, avg(value) AS avg_value
FROM agg_ts
WHERE device_id = 'a1'
GROUP BY 1, device_id
FILL(PREVIOUS)
ORDER BY bucket;

-- 10. Legacy point fill still synthesizes the requested point; result-set forms do not.
SELECT k_timestamp, temperature FROM metric_ts
WHERE plant_id = '1002' AND device_id = '101'
  AND k_timestamp = '2025-11-26 13:41:00+00:00'
FILL(EXACT);
SELECT k_timestamp, temperature FROM metric_ts
WHERE plant_id = '1002' AND device_id = '101'
  AND k_timestamp = '2025-11-26 13:41:00+00:00'
FILL(PREVIOUS);
SELECT k_timestamp, temperature FROM metric_ts
WHERE plant_id = '1002' AND device_id = '101'
  AND k_timestamp >= '2025-11-26 13:41:00+00:00'
  AND k_timestamp <= '2025-11-26 13:41:00+00:00'
FILL(PREVIOUS);
SELECT k_timestamp, temperature FROM metric_ts
WHERE plant_id = '1002' AND device_id = '101'
  AND k_timestamp BETWEEN '2025-11-26 13:41:00+00:00'
                       AND '2025-11-26 13:41:00+00:00'
FILL(PREVIOUS);
-- This grouped equality must be empty, never use legacy point synthesis.
SELECT k_timestamp, plant_id, device_id, avg(temperature) AS avg_temperature
FROM metric_ts
WHERE plant_id = '1002' AND device_id = '101'
  AND k_timestamp = '2025-11-26 13:41:00+00:00'
GROUP BY k_timestamp, plant_id, device_id
FILL(PREVIOUS);
SELECT plant_id, device_id, k_timestamp, temperature
FROM metric_ts
WHERE plant_id = '1002' AND device_id IN ('101', '102')
  AND k_timestamp = '2025-11-26 13:41:00+00:00'
FILL(PREVIOUS)
ORDER BY plant_id, device_id;

-- 11. Invalid query shapes and arguments. The regression master records SQLSTATEs.
-- EXPECT SQLSTATE: 42601
SELECT k_timestamp, temperature FROM metric_ts FILL(PREVIOUS);
-- EXPECT SQLSTATE: 42601
SELECT k_timestamp, temperature FROM metric_ts
WHERE device_id = '101' FILL(PREVIOUS);
-- EXPECT SQLSTATE: 42601
SELECT k_timestamp, temperature FROM metric_ts
WHERE k_timestamp = '2025-11-26 13:41:00+00:00' FILL(PREVIOUS);
-- EXPECT SQLSTATE: 0A000
SELECT k_timestamp, device_id, avg(temperature)
FROM metric_ts GROUP BY k_timestamp, device_id FILL(PREVIOUS);
-- EXPECT SQLSTATE: 0A000
SELECT k_timestamp, device_id, avg(temperature)
FROM metric_ts
WHERE plant_id = '1002' AND device_id = '101'
GROUP BY k_timestamp, device_id FILL(PREVIOUS);
-- EXPECT SQLSTATE: 0A000
SELECT time_bucket_gapfill(k_timestamp, '1m') AS bucket,
       device_id, avg(temperature)
FROM metric_ts GROUP BY 1, device_id FILL(PREVIOUS);
-- EXPECT SQLSTATE: 0A000
SELECT temperature + 1 FROM metric_ts
WHERE plant_id = '1002' AND device_id = '101' FILL(PREVIOUS);
-- EXPECT SQLSTATE: 42601
SELECT k_timestamp, temperature FROM metric_ts
WHERE plant_id = '1002' AND device_id = '101' FILL(PREVIOUS, -1);
-- EXPECT SQLSTATE: 42601
SELECT k_timestamp, temperature FROM metric_ts
WHERE plant_id = '1002' AND device_id = '101' FILL(EXACT, 1000);
-- EXPECT SQLSTATE: 42601
SELECT k_timestamp, temperature FROM metric_ts
WHERE plant_id = '1002' AND device_id = '101' FILL(CONSTANT, humidity);
-- EXPECT SQLSTATE: 0A000
SELECT time_bucket_gapfill(k_timestamp, '1m') AS bucket,
       plant_id, device_id, interpolate(avg(temperature), PREV)
FROM metric_ts GROUP BY 1, plant_id, device_id FILL(PREVIOUS);
-- EXPECT SQLSTATE: 42601
SELECT k_timestamp, temperature FROM metric_ts
WHERE plant_id = '1002' AND device_id = '101' FILL(PREVIOUS, 1.5);
-- EXPECT SQLSTATE: 42601
SELECT k_timestamp, temperature FROM metric_ts
WHERE plant_id = '1002' AND device_id = '101' FILL(NEXT, 1, 2);
-- EXPECT SQLSTATE: 42601
SELECT k_timestamp, temperature FROM metric_ts
WHERE plant_id = '1002' AND device_id = '101' FILL(LINEAR, 60000, -1);
-- EXPECT SQLSTATE: 42601
SELECT k_timestamp, temperature FROM metric_ts
WHERE plant_id = '1002' AND device_id = '101' FILL(CONSTANT, NULL);
SELECT k_timestamp, temperature FROM metric_ts
WHERE plant_id = '1002' AND device_id = '101'
FILL(CONSTANT, 'ABCDE') ORDER BY k_timestamp;
SELECT k_timestamp, note FROM strategy_ts
WHERE device_id = 's1'
FILL(CONSTANT, 'ABCDE') ORDER BY k_timestamp;

-- 12. Prepared-statement parameters may change row counts, not the FILL contract.
PREPARE fill_range_q (TIMESTAMPTZ, TIMESTAMPTZ, VARCHAR, VARCHAR) AS
SELECT k_timestamp, temperature
FROM metric_ts
WHERE k_timestamp >= $1 AND k_timestamp <= $2
  AND plant_id = $3 AND device_id = $4
FILL(PREVIOUS)
ORDER BY k_timestamp;
EXECUTE fill_range_q('2025-11-26 13:40:00+00:00',
                     '2025-11-26 13:44:00+00:00', '1002', '101');
EXECUTE fill_range_q('2025-11-26 13:41:00+00:00',
                     '2025-11-26 13:41:00+00:00', '1002', '101');
DEALLOCATE fill_range_q;

-- 13. FILL-01/03/04/06/08: staggered candidates, leading/trailing NULL,
-- an all-NULL partition, single-row partitions, and NULL ordinary tags.
-- Insert out of time order so physical arrival order cannot determine filling.
CREATE TABLE candidate_ts (
    k_timestamp TIMESTAMPTZ NOT NULL,
    v INT8,
    w INT8,
    group_key VARCHAR(8)
) TAGS (device_id VARCHAR(8) NOT NULL, label VARCHAR(8))
PRIMARY TAGS (device_id);
INSERT INTO candidate_ts VALUES
('2026-01-01 00:00:04+00:00', 40, NULL, 'a', 'd1', NULL),
('2026-01-01 00:00:00+00:00', NULL, NULL, 'a', 'd1', NULL),
('2026-01-01 00:00:02+00:00', NULL, 200, 'a', 'd1', NULL),
('2026-01-01 00:00:07+00:00', NULL, NULL, 'a', 'd1', NULL),
('2026-01-01 00:00:01+00:00', 10, NULL, 'a', 'd1', NULL),
('2026-01-01 00:00:06+00:00', NULL, NULL, 'a', 'd1', NULL),
('2026-01-01 00:00:05+00:00', NULL, 500, 'a', 'd1', NULL),
('2026-01-01 00:00:03+00:00', NULL, NULL, 'a', 'd1', NULL),
('2026-01-01 00:00:01+00:00', 1000, 2000, 'b', 'd2', 'other'),
('2026-01-01 00:00:03+00:00', NULL, NULL, 'b', 'd2', 'other'),
('2026-01-01 00:00:00+00:00', NULL, NULL, NULL, 'd3', NULL),
('2026-01-01 00:00:03+00:00', NULL, NULL, NULL, 'd3', NULL),
('2026-01-01 00:00:02+00:00', 0, 0, '', 'single', ''),
('2026-01-01 00:00:02+00:00', NULL, NULL, NULL, 'nullone', NULL);

-- CAND-EXACT: exactly 14 rows; all-NULL groups cannot borrow.
SELECT device_id, k_timestamp, v, w, group_key, label FROM candidate_ts
WHERE device_id IN ('d1', 'd2', 'd3', 'single', 'nullone', 'absent')
FILL(EXACT) ORDER BY device_id, k_timestamp;

-- CAND-PREVIOUS: exactly 14 rows; all-NULL groups cannot borrow.
SELECT device_id, k_timestamp, v, w, group_key, label FROM candidate_ts
WHERE device_id IN ('d1', 'd2', 'd3', 'single', 'nullone', 'absent')
FILL(PREVIOUS) ORDER BY device_id, k_timestamp;

-- CAND-NEXT: exactly 14 rows; all-NULL groups cannot borrow.
SELECT device_id, k_timestamp, v, w, group_key, label FROM candidate_ts
WHERE device_id IN ('d1', 'd2', 'd3', 'single', 'nullone', 'absent')
FILL(NEXT) ORDER BY device_id, k_timestamp;

-- CAND-CLOSER: exactly 14 rows; all-NULL groups cannot borrow.
SELECT device_id, k_timestamp, v, w, group_key, label FROM candidate_ts
WHERE device_id IN ('d1', 'd2', 'd3', 'single', 'nullone', 'absent')
FILL(CLOSER) ORDER BY device_id, k_timestamp;

-- CAND-LINEAR: exactly 14 rows; all-NULL groups cannot borrow.
SELECT device_id, k_timestamp, v, w, group_key, label FROM candidate_ts
WHERE device_id IN ('d1', 'd2', 'd3', 'single', 'nullone', 'absent')
FILL(LINEAR) ORDER BY device_id, k_timestamp;

-- CAND-CONSTANT: exactly 14 rows; all-NULL groups cannot borrow.
SELECT device_id, k_timestamp, v, w, group_key, label FROM candidate_ts
WHERE device_id IN ('d1', 'd2', 'd3', 'single', 'nullone', 'absent')
FILL(CONSTANT, 7) ORDER BY device_id, k_timestamp;

-- 14. Inclusive millisecond limits and asymmetric bilateral bounds.
-- PREVIOUS/NEXT cannot propagate through a chain of newly filled cells.
SELECT k_timestamp, v, w FROM candidate_ts WHERE device_id = 'd1'
FILL(PREVIOUS, 1000) ORDER BY k_timestamp;
SELECT k_timestamp, v, w FROM candidate_ts WHERE device_id = 'd1'
FILL(NEXT, 1000) ORDER BY k_timestamp;
SELECT k_timestamp, v, w FROM candidate_ts WHERE device_id = 'd1'
FILL(CLOSER, 1000) ORDER BY k_timestamp;
SELECT k_timestamp, v, w FROM candidate_ts WHERE device_id = 'd1'
FILL(LINEAR, 1000) ORDER BY k_timestamp;
SELECT k_timestamp, v, w FROM candidate_ts WHERE device_id = 'd1'
FILL(LINEAR, 0, 1000) ORDER BY k_timestamp;
SELECT k_timestamp, v, w FROM candidate_ts WHERE device_id = 'd1'
FILL(LINEAR, 1000, 0) ORDER BY k_timestamp;
SELECT k_timestamp, v, w FROM candidate_ts WHERE device_id = 'd1'
FILL(LINEAR, 1000, 1000) ORDER BY k_timestamp;
SELECT k_timestamp, v, w FROM candidate_ts WHERE device_id = 'd1'
FILL(LINEAR, 0, 0) ORDER BY k_timestamp;
SELECT k_timestamp, v, w FROM candidate_ts WHERE device_id = 'd1'
FILL(PREVIOUS, 9223372036854775807) ORDER BY k_timestamp;
SELECT k_timestamp, v, w FROM candidate_ts WHERE device_id = 'd1'
FILL(NEXT, 9223372036854775807) ORDER BY k_timestamp;
SELECT k_timestamp, v, w FROM candidate_ts WHERE device_id = 'd1'
FILL(CLOSER, 9223372036854775807) ORDER BY k_timestamp;
SELECT k_timestamp, v, w FROM candidate_ts WHERE device_id = 'd1'
FILL(LINEAR, 9223372036854775807, 9223372036854775807) ORDER BY k_timestamp;

-- 15. FILL-05/07: filtering precedes filling; final ordering uses filled values.
-- Alias and repeated projections share the same filled source column.
SELECT t.w AS second_value, t.v AS first_value, t.v AS repeated_value
FROM candidate_ts AS t WHERE t.device_id = 'd1'
FILL(LINEAR) ORDER BY t.v + 1 DESC NULLS LAST, t.k_timestamp;
SELECT v FROM candidate_ts WHERE device_id = 'd1'
FILL(NEXT) ORDER BY k_timestamp DESC;
SELECT * FROM candidate_ts WHERE device_id = 'nullone'
FILL(CONSTANT, 7) ORDER BY k_timestamp;
-- All primary tags are internal auxiliaries when the projection has only time.
SELECT k_timestamp FROM candidate_ts WHERE device_id IN ('d1', 'd2')
FILL(NEXT) ORDER BY k_timestamp, device_id;
-- OR branches form one candidate stream, while physical time distance remains.
SELECT k_timestamp, v, w FROM candidate_ts
WHERE device_id = 'd1'
  AND (k_timestamp < '2026-01-01 00:00:02+00:00'
       OR k_timestamp >= '2026-01-01 00:00:06+00:00')
FILL(PREVIOUS, 4000) ORDER BY k_timestamp;
SELECT k_timestamp, v, w FROM candidate_ts
WHERE device_id = 'd1' AND (v IS NULL OR v >= 40)
FILL(PREVIOUS) ORDER BY k_timestamp;
SELECT k_timestamp, v, w FROM candidate_ts
WHERE device_id = 'd1' AND v IS NOT NULL
FILL(NEXT) ORDER BY k_timestamp;
-- Inclusive BETWEEN, NOT/NOT IN, and reversed column/constant comparisons.
SELECT plant_id, device_id, k_timestamp, temperature FROM metric_ts
WHERE (plant_id, device_id) IN (('1002', '101'), ('1003', '101'))
  AND k_timestamp BETWEEN '2025-11-26 13:39:00+00:00'
                      AND '2025-11-26 13:40:00+00:00'
FILL(PREVIOUS) ORDER BY plant_id, device_id, k_timestamp;
SELECT plant_id, device_id, k_timestamp, temperature FROM metric_ts
WHERE NOT (plant_id <> '1002' OR device_id NOT IN ('101', '102'))
  AND '2025-11-26 13:39:00+00:00' <= k_timestamp
  AND '2025-11-26 13:40:00+00:00' >= k_timestamp
FILL(NEXT) ORDER BY plant_id, device_id, k_timestamp;
SELECT k_timestamp, v FROM candidate_ts
WHERE device_id >= 'd1' AND device_id <= 'd2' AND v IS DISTINCT FROM 40
FILL(PREVIOUS) ORDER BY device_id, k_timestamp;

-- 16. FILL-02/10: nonexistent measurements and contradictory predicates.
SELECT k_timestamp, v FROM candidate_ts WHERE device_id = 'absent'
FILL(EXACT) ORDER BY k_timestamp;
SELECT k_timestamp, v FROM candidate_ts WHERE device_id = 'absent'
FILL(PREVIOUS) ORDER BY k_timestamp;
SELECT k_timestamp, v FROM candidate_ts WHERE device_id = 'absent'
FILL(NEXT) ORDER BY k_timestamp;
SELECT k_timestamp, v FROM candidate_ts WHERE device_id = 'absent'
FILL(CLOSER) ORDER BY k_timestamp;
SELECT k_timestamp, v FROM candidate_ts WHERE device_id = 'absent'
FILL(LINEAR) ORDER BY k_timestamp;
SELECT k_timestamp, v FROM candidate_ts WHERE device_id = 'absent'
FILL(CONSTANT, 7) ORDER BY k_timestamp;
SELECT k_timestamp, v FROM candidate_ts
WHERE device_id = 'd1' AND FALSE FILL(PREVIOUS) ORDER BY k_timestamp;
SELECT k_timestamp, v FROM candidate_ts
WHERE device_id = 'd1' AND k_timestamp > '2026-01-02+00:00'
  AND k_timestamp < '2026-01-01+00:00'
FILL(NEXT) ORDER BY k_timestamp;
-- A singleton time IN remains a result-set query, even after simplification.
SELECT k_timestamp, temperature FROM metric_ts
WHERE plant_id = '1002' AND device_id = '101'
  AND k_timestamp IN ('2025-11-26 13:41:00+00:00')
FILL(PREVIOUS) ORDER BY k_timestamp;
SELECT k_timestamp, temperature FROM metric_ts
WHERE plant_id = '1002' AND device_id = '101'
  AND k_timestamp = '2025-11-26 13:41:00+00:00' AND temperature IS NULL
FILL(PREVIOUS) ORDER BY k_timestamp;

-- 17. CONSTANT value inference vs explicit widths: no narrowing/truncation.
SELECT k_timestamp, bool_value, int2_value, int4_value, int8_value,
       float4_value, float8_value, varchar_value
FROM typed_fill_ts WHERE device_id = 'typed'
FILL(CONSTANT, 32767) ORDER BY k_timestamp;
SELECT k_timestamp, bool_value, int2_value, int4_value, int8_value,
       float4_value, float8_value, varchar_value
FROM typed_fill_ts WHERE device_id = 'typed'
FILL(CONSTANT, 32768) ORDER BY k_timestamp;
SELECT k_timestamp, bool_value, int2_value, int4_value, int8_value,
       float4_value, float8_value, varchar_value
FROM typed_fill_ts WHERE device_id = 'typed'
FILL(CONSTANT, -32769) ORDER BY k_timestamp;
SELECT k_timestamp, bool_value, int2_value, int4_value, int8_value,
       float4_value, float8_value, varchar_value
FROM typed_fill_ts WHERE device_id = 'typed'
FILL(CONSTANT, 2147483648) ORDER BY k_timestamp;
SELECT k_timestamp, bool_value, int2_value, int4_value, int8_value,
       float4_value, float8_value, varchar_value
FROM typed_fill_ts WHERE device_id = 'typed'
FILL(CONSTANT, CAST(7 AS INT8)) ORDER BY k_timestamp;
SELECT k_timestamp, bool_value, int2_value, int4_value, int8_value,
       float4_value, float8_value, varchar_value
FROM typed_fill_ts WHERE device_id = 'typed'
FILL(CONSTANT, CAST(1.25 AS FLOAT4)) ORDER BY k_timestamp;
SELECT k_timestamp, bool_value, int2_value, int4_value, int8_value,
       float4_value, float8_value, varchar_value
FROM typed_fill_ts WHERE device_id = 'typed'
FILL(CONSTANT, CAST(1.25 AS FLOAT8)) ORDER BY k_timestamp;
SELECT k_timestamp, bool_value, int2_value, int4_value, int8_value,
       float4_value, float8_value, varchar_value
FROM typed_fill_ts WHERE device_id = 'typed'
FILL(CONSTANT, '7') ORDER BY k_timestamp;
SELECT k_timestamp, bool_value, int2_value, int4_value, int8_value,
       float4_value, float8_value, varchar_value
FROM typed_fill_ts WHERE device_id = 'typed'
FILL(CONSTANT, '') ORDER BY k_timestamp;
-- Character limits count runes, whereas VARBYTES limits count bytes.
SELECT k_timestamp, nchar_value, nvarchar_value, varbytes_value
FROM typed_fill_ts WHERE device_id = 'typed'
FILL(CONSTANT, '甲乙丙丁') ORDER BY k_timestamp;
SELECT k_timestamp, nchar_value, nvarchar_value, varbytes_value
FROM typed_fill_ts WHERE device_id = 'typed'
FILL(CONSTANT, '甲乙丙丁戊') ORDER BY k_timestamp;
SELECT k_timestamp, varbytes_value FROM typed_fill_ts WHERE device_id = 'typed'
FILL(CONSTANT, CAST('1234' AS VARBYTES)) ORDER BY k_timestamp;
SELECT k_timestamp, varbytes_value FROM typed_fill_ts WHERE device_id = 'typed'
FILL(CONSTANT, CAST('12345' AS VARBYTES)) ORDER BY k_timestamp;

-- 18. DECIMAL aggregate results: preserve integers above 2^53, interpolate
-- positive/negative fractions without integer truncation. MAX stays INT8, so
-- LINEAR must produce different decimal/integer results for half-integer gaps.
SELECT device_id, k_timestamp, sum(value) AS decimal_sum,
       max(value) AS integer_max
FROM large_integer_linear_ts
GROUP BY device_id, k_timestamp
FILL(EXACT) ORDER BY device_id, k_timestamp;
SELECT device_id, k_timestamp, sum(value) AS decimal_sum,
       max(value) AS integer_max
FROM large_integer_linear_ts
GROUP BY device_id, k_timestamp
FILL(PREVIOUS) ORDER BY device_id, k_timestamp;
SELECT device_id, k_timestamp, sum(value) AS decimal_sum,
       max(value) AS integer_max
FROM large_integer_linear_ts
GROUP BY device_id, k_timestamp
FILL(NEXT) ORDER BY device_id, k_timestamp;
SELECT device_id, k_timestamp, sum(value) AS decimal_sum,
       max(value) AS integer_max
FROM large_integer_linear_ts
GROUP BY device_id, k_timestamp
FILL(CLOSER) ORDER BY device_id, k_timestamp;
SELECT device_id, k_timestamp, sum(value) AS decimal_sum,
       max(value) AS integer_max
FROM large_integer_linear_ts
GROUP BY device_id, k_timestamp
FILL(LINEAR) ORDER BY device_id, k_timestamp;
SELECT device_id, k_timestamp, sum(value) AS decimal_sum,
       max(value) AS integer_max
FROM large_integer_linear_ts
GROUP BY device_id, k_timestamp
FILL(CONSTANT, 7) ORDER BY device_id, k_timestamp;
SELECT k_timestamp, sum(value) AS decimal_sum, avg(value) AS decimal_avg
FROM integer_linear_ts GROUP BY device_id, k_timestamp
FILL(LINEAR) ORDER BY k_timestamp;

-- 19. Grouping keys (including NULL) are protected and isolate candidate state.
CREATE TABLE grouped_fill_ts (
    k_timestamp TIMESTAMPTZ NOT NULL,
    value INT8,
    dimension VARCHAR(8)
) TAGS (device_id VARCHAR(8) NOT NULL) PRIMARY TAGS (device_id);
INSERT INTO grouped_fill_ts VALUES
('2026-01-01 01:00:00+00:00', 10, 'a', 'g1'),
('2026-01-01 01:00:01+00:00', 100, 'b', 'g1'),
('2026-01-01 01:00:02+00:00', NULL, 'a', 'g1'),
('2026-01-01 01:00:03+00:00', NULL, 'b', 'g1'),
('2026-01-01 01:00:04+00:00', 30, 'a', 'g1'),
('2026-01-01 01:00:05+00:00', 300, 'b', 'g1'),
('2026-01-01 01:00:00+00:00', 7, NULL, 'g2'),
('2026-01-01 01:00:02+00:00', NULL, NULL, 'g2'),
('2026-01-01 01:00:04+00:00', 9, NULL, 'g2');
SELECT device_id, dimension, k_timestamp, avg(value) AS value
FROM grouped_fill_ts GROUP BY device_id, dimension, k_timestamp
FILL(PREVIOUS) ORDER BY device_id, dimension NULLS FIRST, k_timestamp;
SELECT device_id, dimension, k_timestamp, avg(value) AS value
FROM grouped_fill_ts GROUP BY device_id, dimension, k_timestamp
FILL(NEXT) ORDER BY device_id, dimension NULLS FIRST, k_timestamp;
SELECT device_id, dimension, k_timestamp, avg(value) AS value
FROM grouped_fill_ts GROUP BY device_id, dimension, k_timestamp
FILL(CLOSER) ORDER BY device_id, dimension NULLS FIRST, k_timestamp;
SELECT device_id, dimension, k_timestamp, avg(value) AS value
FROM grouped_fill_ts GROUP BY device_id, dimension, k_timestamp
FILL(LINEAR) ORDER BY device_id, dimension NULLS FIRST, k_timestamp;
SELECT device_id, dimension, k_timestamp, avg(value) AS value
FROM grouped_fill_ts GROUP BY device_id, dimension, k_timestamp
FILL(CONSTANT, 7) ORDER BY device_id, dimension NULLS FIRST, k_timestamp;
-- No time axis: directional strategies leave NULL aggregate results alone.
SELECT device_id, sum(v) AS total, count(v) AS samples, count(*) AS rows
FROM candidate_ts GROUP BY device_id
FILL(EXACT) ORDER BY device_id;
SELECT device_id, sum(v) AS total, count(v) AS samples, count(*) AS rows
FROM candidate_ts GROUP BY device_id
FILL(PREVIOUS) ORDER BY device_id;
SELECT device_id, sum(v) AS total, count(v) AS samples, count(*) AS rows
FROM candidate_ts GROUP BY device_id
FILL(NEXT) ORDER BY device_id;
SELECT device_id, sum(v) AS total, count(v) AS samples, count(*) AS rows
FROM candidate_ts GROUP BY device_id
FILL(CLOSER) ORDER BY device_id;
SELECT device_id, sum(v) AS total, count(v) AS samples, count(*) AS rows
FROM candidate_ts GROUP BY device_id
FILL(LINEAR) ORDER BY device_id;
SELECT device_id, sum(v) AS total, count(v) AS samples, count(*) AS rows
FROM candidate_ts GROUP BY device_id
FILL(CONSTANT, 7) ORDER BY device_id;
-- Repeated ordinary buckets remain grouping keys; aliases/ordinals do not create a time axis.
SELECT time_bucket(k_timestamp, '1s') AS bucket, device_id, avg(v) AS value
FROM candidate_ts GROUP BY bucket, 2, time_bucket(k_timestamp, '1s')
FILL(LINEAR) ORDER BY device_id, bucket;
-- A grouped primary timestamp supplies the axis; ordinary buckets remain
-- partition keys, so candidates cannot cross their bucket edges.
SELECT k_timestamp, device_id, avg(v) AS value FROM candidate_ts
GROUP BY k_timestamp, device_id,
         time_bucket(k_timestamp, '2s'), time_bucket(k_timestamp, '3s')
FILL(PREVIOUS) ORDER BY device_id, k_timestamp;
-- CONSTANT works without an axis; all ordinary buckets remain grouping keys.
SELECT device_id, time_bucket(k_timestamp, '2s') AS b2,
       time_bucket(k_timestamp, '3s') AS b3, avg(v) AS value
FROM candidate_ts GROUP BY device_id, b2, b3
FILL(CONSTANT, 7) ORDER BY device_id, b2, b3;

-- Multiple ordinary buckets supply no axis; direction strategies preserve NULL.
SELECT device_id, avg(v) FROM candidate_ts
GROUP BY device_id, time_bucket(k_timestamp, '2s'), time_bucket(k_timestamp, '3s')
FILL(PREVIOUS)
ORDER BY device_id, time_bucket(k_timestamp, '2s'), time_bucket(k_timestamp, '3s');

-- 20. Gapfill + six strategies: absent d4 has no sequence; d2 has one bucket;
-- leading/trailing WHERE space must not extend either observed sequence.
CREATE TABLE gap_matrix_ts (
    k_timestamp TIMESTAMPTZ NOT NULL, value INT8
) TAGS (device_id VARCHAR(8) NOT NULL) PRIMARY TAGS (device_id);
INSERT INTO gap_matrix_ts VALUES
('2026-01-01 02:00:00+00:00', 10, 'd1'),
('2026-01-01 02:00:01+00:00', NULL, 'd1'),
('2026-01-01 02:00:04+00:00', 50, 'd1'),
('2026-01-01 02:00:02+00:00', NULL, 'd2'),
('2026-01-01 02:00:01+00:00', NULL, 'd3'),
('2026-01-01 02:00:03+00:00', NULL, 'd3');
SELECT time_bucket_gapfill(k_timestamp, '1s') AS bucket,
       device_id, avg(value) AS value, count(value) AS samples
FROM gap_matrix_ts
WHERE device_id IN ('d1', 'd2', 'd3', 'd4')
  AND k_timestamp >= '2026-01-01 01:59:59+00:00'
  AND k_timestamp <= '2026-01-01 02:00:06+00:00'
GROUP BY bucket, device_id
FILL(EXACT) ORDER BY device_id, bucket;
SELECT time_bucket_gapfill(k_timestamp, '1s') AS bucket,
       device_id, avg(value) AS value, count(value) AS samples
FROM gap_matrix_ts
WHERE device_id IN ('d1', 'd2', 'd3', 'd4')
  AND k_timestamp >= '2026-01-01 01:59:59+00:00'
  AND k_timestamp <= '2026-01-01 02:00:06+00:00'
GROUP BY bucket, device_id
FILL(PREVIOUS) ORDER BY device_id, bucket;
SELECT time_bucket_gapfill(k_timestamp, '1s') AS bucket,
       device_id, avg(value) AS value, count(value) AS samples
FROM gap_matrix_ts
WHERE device_id IN ('d1', 'd2', 'd3', 'd4')
  AND k_timestamp >= '2026-01-01 01:59:59+00:00'
  AND k_timestamp <= '2026-01-01 02:00:06+00:00'
GROUP BY bucket, device_id
FILL(NEXT) ORDER BY device_id, bucket;
SELECT time_bucket_gapfill(k_timestamp, '1s') AS bucket,
       device_id, avg(value) AS value, count(value) AS samples
FROM gap_matrix_ts
WHERE device_id IN ('d1', 'd2', 'd3', 'd4')
  AND k_timestamp >= '2026-01-01 01:59:59+00:00'
  AND k_timestamp <= '2026-01-01 02:00:06+00:00'
GROUP BY bucket, device_id
FILL(CLOSER) ORDER BY device_id, bucket;
SELECT time_bucket_gapfill(k_timestamp, '1s') AS bucket,
       device_id, avg(value) AS value, count(value) AS samples
FROM gap_matrix_ts
WHERE device_id IN ('d1', 'd2', 'd3', 'd4')
  AND k_timestamp >= '2026-01-01 01:59:59+00:00'
  AND k_timestamp <= '2026-01-01 02:00:06+00:00'
GROUP BY bucket, device_id
FILL(LINEAR) ORDER BY device_id, bucket;
SELECT time_bucket_gapfill(k_timestamp, '1s') AS bucket,
       device_id, avg(value) AS value, count(value) AS samples
FROM gap_matrix_ts
WHERE device_id IN ('d1', 'd2', 'd3', 'd4')
  AND k_timestamp >= '2026-01-01 01:59:59+00:00'
  AND k_timestamp <= '2026-01-01 02:00:06+00:00'
GROUP BY bucket, device_id
FILL(CONSTANT, 7) ORDER BY device_id, bucket;
SELECT time_bucket_gapfill(k_timestamp, '1s') AS bucket,
       device_id, avg(value) AS value, count(value) AS samples
FROM gap_matrix_ts
WHERE device_id IN ('d1', 'd2', 'd3', 'd4')
  AND k_timestamp >= '2026-01-01 01:59:59+00:00'
  AND k_timestamp <= '2026-01-01 02:00:06+00:00'
GROUP BY bucket, device_id
FILL(PREVIOUS, 1000) ORDER BY device_id, bucket;
SELECT time_bucket_gapfill(k_timestamp, '1s') AS bucket,
       device_id, avg(value) AS value, count(value) AS samples
FROM gap_matrix_ts
WHERE device_id IN ('d1', 'd2', 'd3', 'd4')
  AND k_timestamp >= '2026-01-01 01:59:59+00:00'
  AND k_timestamp <= '2026-01-01 02:00:06+00:00'
GROUP BY bucket, device_id
FILL(NEXT, 1000) ORDER BY device_id, bucket;
SELECT time_bucket_gapfill(k_timestamp, '1s') AS bucket,
       device_id, avg(value) AS value, count(value) AS samples
FROM gap_matrix_ts
WHERE device_id IN ('d1', 'd2', 'd3', 'd4')
  AND k_timestamp >= '2026-01-01 01:59:59+00:00'
  AND k_timestamp <= '2026-01-01 02:00:06+00:00'
GROUP BY bucket, device_id
FILL(CLOSER, 1000) ORDER BY device_id, bucket;
SELECT time_bucket_gapfill(k_timestamp, '1s') AS bucket,
       device_id, avg(value) AS value, count(value) AS samples
FROM gap_matrix_ts
WHERE device_id IN ('d1', 'd2', 'd3', 'd4')
  AND k_timestamp >= '2026-01-01 01:59:59+00:00'
  AND k_timestamp <= '2026-01-01 02:00:06+00:00'
GROUP BY bucket, device_id
FILL(LINEAR, 1000, 1000) ORDER BY device_id, bucket;
-- Empty grouped and gapfill inputs must both return zero rows.
SELECT k_timestamp, device_id, avg(value) FROM gap_matrix_ts
WHERE device_id = 'absent' GROUP BY k_timestamp, device_id
FILL(CONSTANT, 7) ORDER BY device_id, k_timestamp;
SELECT time_bucket_gapfill(k_timestamp, '1s') AS bucket, device_id, avg(value)
FROM gap_matrix_ts WHERE device_id = 'absent' GROUP BY bucket, device_id
FILL(PREVIOUS) ORDER BY device_id, bucket;

-- 21. Prepared plan reuse: same/equal/reversed bounds, different measurements,
-- NULL parameter, and a later nonempty execution must retain range semantics.
PREPARE fill_reuse (TIMESTAMPTZ, TIMESTAMPTZ, VARCHAR) AS
SELECT k_timestamp, v, w FROM candidate_ts
WHERE device_id = $3 AND k_timestamp >= $1 AND k_timestamp <= $2
FILL(NEXT) ORDER BY k_timestamp;
EXECUTE fill_reuse('2026-01-01 00:00:01+00:00', '2026-01-01 00:00:03+00:00', 'd1');
EXECUTE fill_reuse('2026-01-01 00:00:03+00:00', '2026-01-01 00:00:03+00:00', 'd1');
EXECUTE fill_reuse('2026-01-01 00:00:04+00:00', '2026-01-01 00:00:01+00:00', 'd1');
EXECUTE fill_reuse('2026-01-01 00:00:00+00:00', '2026-01-01 00:00:07+00:00', 'd2');
EXECUTE fill_reuse(NULL, '2026-01-01 00:00:07+00:00', 'd1');
EXECUTE fill_reuse('2026-01-01 00:00:00+00:00', '2026-01-01 00:00:07+00:00', 'd1');
DEALLOCATE fill_reuse;
PREPARE fill_point (TIMESTAMPTZ) AS
SELECT k_timestamp, temperature FROM metric_ts
WHERE plant_id = '1002' AND device_id = '101' AND k_timestamp = $1
FILL(PREVIOUS);
EXECUTE fill_point('2025-11-26 13:41:00+00:00');
EXECUTE fill_point('2025-11-26 13:40:00+00:00');
DEALLOCATE fill_point;

-- 22. Unsupported combinations: each must fail without creating objects.
-- EXPECT SQLSTATE: 0A000 (scalar projection)
SELECT k_timestamp, coalesce(v, 0) FROM candidate_ts
WHERE device_id = 'd1' FILL(PREVIOUS);
-- EXPECT SQLSTATE: 0A000 (scalar expression around an aggregate)
SELECT device_id, avg(v) + 1 FROM candidate_ts
GROUP BY device_id FILL(CONSTANT, 7);
-- EXPECT SQLSTATE: 0A000 (column-to-column filter)
SELECT v FROM candidate_ts WHERE device_id = 'd1' AND v = w FILL(PREVIOUS);
-- EXPECT SQLSTATE: 0A000 (computed filter operand)
SELECT v FROM candidate_ts WHERE device_id = 'd1' AND v + 1 > 0 FILL(PREVIOUS);
-- EXPECT SQLSTATE: 0A000 (LIKE)
SELECT v FROM candidate_ts WHERE device_id LIKE 'd%' FILL(PREVIOUS);
-- EXPECT SQLSTATE: 0A000 (WHERE subquery)
SELECT v FROM candidate_ts WHERE device_id = 'd1' AND EXISTS (SELECT 1) FILL(PREVIOUS);
-- EXPECT SQLSTATE: 0A000 (window function)
SELECT k_timestamp, row_number() OVER () FROM candidate_ts
WHERE device_id = 'd1' FILL(PREVIOUS);
-- EXPECT SQLSTATE: 0A000 (derived table context)
SELECT * FROM (SELECT k_timestamp, v FROM candidate_ts
WHERE device_id = 'd1' FILL(PREVIOUS)) AS filled;
-- EXPECT SQLSTATE: 0A000 (scalar subquery context)
SELECT (SELECT v FROM candidate_ts WHERE device_id = 'single' FILL(PREVIOUS));
-- EXPECT SQLSTATE: 0A000 (parenthesized set operation context)
(SELECT v FROM candidate_ts WHERE device_id = 'd1' FILL(PREVIOUS))
UNION ALL (SELECT v FROM candidate_ts WHERE device_id = 'd2');
-- EXPECT SQLSTATE: 0A000 (CTAS context)
CREATE TABLE defaultdb.fill_forbidden_ctas AS
SELECT v FROM candidate_ts WHERE device_id = 'd1' FILL(PREVIOUS);
-- EXPECT SQLSTATE: 0A000 (view context)
CREATE VIEW defaultdb.fill_forbidden_view AS
SELECT v FROM candidate_ts WHERE device_id = 'd1' FILL(PREVIOUS);
-- EXPECT SQLSTATE: 42601 (CTE context)
WITH filled AS (SELECT v FROM candidate_ts WHERE device_id = 'd1' FILL(PREVIOUS))
SELECT * FROM filled;
-- EXPECT SQLSTATE: 42601 (LIMIT/OFFSET are outside the FILL grammar)
SELECT v FROM candidate_ts WHERE device_id = 'd1' FILL(PREVIOUS) LIMIT 1;
-- EXPECT SQLSTATE: 42601
SELECT v FROM candidate_ts WHERE device_id = 'd1' FILL(PREVIOUS) OFFSET 1;
-- EXPECT SQLSTATE: 42601 (DISTINCT)
SELECT DISTINCT v FROM candidate_ts WHERE device_id = 'd1' FILL(PREVIOUS);
-- EXPECT SQLSTATE: 42601 (HAVING)
SELECT device_id, avg(v) FROM candidate_ts
GROUP BY device_id HAVING count(*) > 0 FILL(PREVIOUS);
-- EXPECT SQLSTATE: 22003 (integer range exceeds int64)
SELECT v FROM candidate_ts WHERE device_id = 'd1' FILL(PREVIOUS, 9223372036854775808);
-- EXPECT SQLSTATE: 42601 (CLOSER has at most one distance)
SELECT v FROM candidate_ts WHERE device_id = 'd1' FILL(CLOSER, 1, 2);
-- EXPECT SQLSTATE: 42601 (CONSTANT requires a value)
SELECT v FROM candidate_ts WHERE device_id = 'd1' FILL(CONSTANT);
-- EXPECT SQLSTATE: 42601 (constant functions are outside the accepted grammar)
SELECT v FROM candidate_ts WHERE device_id = 'd1' FILL(CONSTANT, abs(-7));
-- EXPECT SQLSTATE: 22P02 (bad constant expressions fail even with empty input)
SELECT v FROM candidate_ts WHERE device_id = 'd1' AND FALSE
FILL(CONSTANT, CAST('invalid' AS INT));

-- 23. FILL-12: verify original NULLs/zero values and object-definition rejection.
SELECT device_id, k_timestamp, v, w, group_key, label FROM candidate_ts
ORDER BY device_id, k_timestamp;
SELECT plant_id, device_id, count(*) AS original_rows,
       count(temperature) AS original_nonnull FROM metric_ts
GROUP BY plant_id, device_id ORDER BY plant_id, device_id;
SELECT table_name FROM [SHOW TABLES FROM defaultdb]
WHERE table_name IN ('fill_forbidden_ctas', 'fill_forbidden_view') ORDER BY table_name;

-- 24. Timestamp data columns are fill targets; the primary timestamp is not.
-- Include TIMESTAMP and TIMESTAMPTZ families, plus offset rendering.
CREATE TABLE timestamp_fill_ts (
    k_timestamp TIMESTAMPTZ NOT NULL,
    observed_at TIMESTAMP,
    received_at TIMESTAMPTZ,
    value INT8
) TAGS (device_id INT NOT NULL) PRIMARY TAGS (device_id);
INSERT INTO timestamp_fill_ts VALUES
('2026-01-01 03:00:00+00:00', '2025-12-31 23:00:00', '2026-01-01 07:00:00+08:00', 10, 1),
('2026-01-01 03:01:00+00:00', NULL, NULL, NULL, 1),
('2026-01-01 03:02:00+00:00', '2026-01-01 01:00:00', '2026-01-01 09:00:00+08:00', 30, 1);
SELECT * FROM timestamp_fill_ts WHERE device_id = 1
FILL(PREVIOUS) ORDER BY k_timestamp;
SELECT * FROM timestamp_fill_ts WHERE device_id = 1
FILL(NEXT) ORDER BY k_timestamp;
SELECT * FROM timestamp_fill_ts WHERE device_id = 1
FILL(CLOSER) ORDER BY k_timestamp;
SELECT * FROM timestamp_fill_ts WHERE device_id = 1
FILL(LINEAR) ORDER BY k_timestamp;
SELECT * FROM timestamp_fill_ts WHERE device_id = 1
FILL(CONSTANT, CAST('2026-01-02 00:00:00' AS TIMESTAMP)) ORDER BY k_timestamp;
SELECT * FROM timestamp_fill_ts WHERE device_id = 1
FILL(CONSTANT, CAST('2026-01-02 00:00:00+00:00' AS TIMESTAMPTZ)) ORDER BY k_timestamp;
SET timezone = 'Asia/Shanghai';
SELECT * FROM timestamp_fill_ts WHERE device_id = 1
FILL(LINEAR) ORDER BY k_timestamp DESC;
SET timezone = 'UTC';

-- 25. Long distances must not use overflowing UnixNano/time.Duration math.
-- TIMESTAMPTZ's millisecond storage supports a span larger than 292 years.
CREATE TABLE long_span_ts (
    k_timestamp TIMESTAMPTZ NOT NULL, value INT8
) TAGS (device_id INT NOT NULL) PRIMARY TAGS (device_id);
INSERT INTO long_span_ts VALUES
('1800-01-01 00:00:00+00:00', -10, 1),
('2000-01-01 00:00:00+00:00', NULL, 1),
('2400-01-01 00:00:00+00:00', 20, 1);
SELECT k_timestamp, value FROM long_span_ts WHERE device_id = 1
FILL(PREVIOUS, 9223372036854775807) ORDER BY k_timestamp;
SELECT k_timestamp, value FROM long_span_ts WHERE device_id = 1
FILL(NEXT, 9223372036854775807) ORDER BY k_timestamp;
SELECT k_timestamp, value FROM long_span_ts WHERE device_id = 1
FILL(CLOSER) ORDER BY k_timestamp;
SELECT k_timestamp, value FROM long_span_ts WHERE device_id = 1
FILL(LINEAR) ORDER BY k_timestamp;

-- 26. Signed integer truncation: +/-10/3 become +/-3; preserve real endpoints.
INSERT INTO integer_linear_ts VALUES
('2025-11-26 15:00:00+00:00', 0, 'positive'),
('2025-11-26 15:01:00+00:00', NULL, 'positive'),
('2025-11-26 15:03:00+00:00', 10, 'positive'),
('2025-11-26 15:00:00+00:00', 0, 'negative'),
('2025-11-26 15:01:00+00:00', NULL, 'negative'),
('2025-11-26 15:03:00+00:00', -10, 'negative');
SELECT device_id, k_timestamp, value FROM integer_linear_ts
WHERE device_id IN ('positive', 'negative')
FILL(LINEAR) ORDER BY device_id, k_timestamp;

-- 27. Gapfill also partitions by ordinary grouping columns, including NULL.
SELECT device_id, dimension, time_bucket_gapfill(k_timestamp, '1s') AS bucket,
       avg(value) AS value FROM grouped_fill_ts
GROUP BY device_id, dimension, bucket
FILL(LINEAR) ORDER BY device_id, dimension NULLS FIRST, bucket;
-- Filled aggregate values, rather than the original NULLs, control final sort.
SELECT time_bucket_gapfill(k_timestamp, '1s') AS bucket,
       device_id, avg(value) AS value FROM gap_matrix_ts
GROUP BY bucket, device_id
FILL(LINEAR) ORDER BY value DESC NULLS LAST, device_id, bucket;

-- 28. More invalid shapes: source tables, write contexts, and invalid constants.
CREATE TABLE defaultdb.ts_fill_extension_sink (value INT8);
-- EXPECT SQLSTATE: 42601 (relational source)
SELECT value FROM defaultdb.ts_fill_extension_sink WHERE value = 1 FILL(PREVIOUS);
-- EXPECT SQLSTATE: 42601 (multiple TS tables)
SELECT a.v FROM candidate_ts AS a JOIN candidate_ts AS b
ON a.device_id = b.device_id WHERE a.device_id = 'd1' FILL(PREVIOUS);
-- EXPECT SQLSTATE: 42601 (INSERT SELECT, rejected by the single-table check)
INSERT INTO defaultdb.ts_fill_extension_sink
SELECT v FROM candidate_ts WHERE device_id = 'd1' FILL(PREVIOUS);
-- EXPECT SQLSTATE: 42601 (FROM subquery)
SELECT v FROM (SELECT * FROM candidate_ts) AS source
WHERE device_id = 'd1' FILL(PREVIOUS);
-- EXPECT SQLSTATE: 0A000 (CAST of a filter column)
SELECT v FROM candidate_ts WHERE device_id = 'd1' AND CAST(v AS FLOAT8) > 1 FILL(NEXT);
-- EXPECT SQLSTATE: 42601 (unsupported DISTINCT ON)
SELECT DISTINCT ON (v) v FROM candidate_ts WHERE device_id = 'd1' FILL(PREVIOUS);
-- EXPECT SQLSTATE: 42601 (distance requires an integer literal)
SELECT v FROM candidate_ts WHERE device_id = 'd1' FILL(NEXT, '1000');
-- EXPECT SQLSTATE: 42601
SELECT v FROM candidate_ts WHERE device_id = 'd1' FILL(LINEAR, NULL);
-- EXPECT SQLSTATE: 42601 (EXACT accepts no constant)
SELECT v FROM candidate_ts WHERE device_id = 'd1' FILL(EXACT, true);
-- EXPECT SQLSTATE: 42601 (CONSTANT does not accept a range)
SELECT v FROM candidate_ts WHERE device_id = 'd1' FILL(CONSTANT, 7, 1000);
-- EXPECT SQLSTATE: 42601 (CONSTANT does not accept prepared parameters)
PREPARE fill_bad_constant (INT8) AS
SELECT v FROM candidate_ts WHERE device_id = 'd1' FILL(CONSTANT, $1);
-- A failure must not poison the session or write any rows into the target.
SELECT count(*) AS rows_written FROM defaultdb.ts_fill_extension_sink;
DROP TABLE defaultdb.ts_fill_extension_sink;
SELECT count(*) AS rows_after_errors, count(v) AS nonnull_after_errors
FROM candidate_ts;

-- 29. Procedure parameter binding and reuse must preserve result-set semantics.
-- Keep each procedure body on one line for the regression statement splitter.
CREATE PROCEDURE fill_detail_proc(from_time TIMESTAMPTZ, to_time TIMESTAMPTZ, measurement VARCHAR) $$BEGIN SELECT k_timestamp, v, w FROM candidate_ts WHERE device_id = measurement AND k_timestamp >= from_time AND k_timestamp <= to_time FILL(PREVIOUS) ORDER BY k_timestamp; END $$;
CALL fill_detail_proc('2026-01-01 00:00:00+00:00', '2026-01-01 00:00:07+00:00', 'd1');
CALL fill_detail_proc('2026-01-01 00:00:03+00:00', '2026-01-01 00:00:03+00:00', 'd1');
CALL fill_detail_proc('2026-01-01 00:00:04+00:00', '2026-01-01 00:00:01+00:00', 'd1');
CALL fill_detail_proc('2026-01-01 00:00:00+00:00', '2026-01-01 00:00:07+00:00', 'd2');
-- Repeated calls and tighter bounds must rebuild candidates from the new input.
CALL fill_detail_proc('2026-01-01 00:00:00+00:00', '2026-01-01 00:00:07+00:00', 'd1');
CALL fill_detail_proc('2026-01-01 00:00:02+00:00', '2026-01-01 00:00:03+00:00', 'd1');
CALL fill_detail_proc('2026-01-01 00:00:00+00:00', '2026-01-01 00:00:07+00:00', 'absent');
CREATE PROCEDURE fill_group_proc(measurement VARCHAR) $$BEGIN SELECT k_timestamp, avg(v) AS value FROM candidate_ts WHERE device_id = measurement GROUP BY k_timestamp, device_id FILL(LINEAR) ORDER BY k_timestamp; END $$;
CALL fill_group_proc('d1');
CALL fill_group_proc('d3');
CALL fill_group_proc('absent');
CALL fill_group_proc('d1');

USE defaultdb;
DROP DATABASE ts_fill_extension_test CASCADE;
