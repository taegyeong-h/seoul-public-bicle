-- CREATE SCHEMA IF NOT EXISTS dw;
-- CREATE TABLE IF NOT EXISTS dw.dim_bike_station (
--     station_cd           VARCHAR(50) PRIMARY KEY,  -- [PK] 대여소 ID
--     station_no           INTEGER,                  -- 대여소 번호
--     station_nm           VARCHAR(255),             -- 대여소 이름
--     station_lat          NUMERIC(10, 8),           -- 위도
--     station_lon          NUMERIC(11, 8),           -- 경도
--     rack_tot_cnt         INTEGER,                  -- 거치대 수
--     parking_bike_tot_cnt INTEGER,                  -- 주차된 자전거 수
--     shared               INTEGER,                  -- 거치율
--     created_at           TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
--     last_updated         TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
--     is_deleted           BOOLEAN DEFAULT FALSE
-- );

MERGE INTO {target_table} AS target
USING {source_table} AS source
ON (target.station_cd = source.stationid)

-- 1. 기존에 존재하는 대여소 정보 수정 (UPDATE)
WHEN MATCHED THEN
    UPDATE SET
        station_no           = CAST(NULLIF(SPLIT_PART(source.stationname, '.', 1), '') AS INTEGER),
        station_nm           = TRIM(SPLIT_PART(source.stationname, '.', 2)),
        station_lat          = NULLIF(source.stationlatitude, '')::NUMERIC(10, 8),
        station_lon          = NULLIF(source.stationlongitude, '')::NUMERIC(11, 8),
        rack_tot_cnt         = NULLIF(source.racktotcnt, '')::INTEGER,
        parking_bike_tot_cnt = NULLIF(source.parkingbiketotcnt, '')::INTEGER,
        shared               = NULLIF(source.shared, '')::INTEGER,
        last_updated         = CURRENT_TIMESTAMP,
        is_deleted           = FALSE

-- 2. 신규 대여소 정보 추가 (INSERT)
WHEN NOT MATCHED THEN
    INSERT (
        station_cd,
        station_no,
        station_nm,
        station_lat,
        station_lon,
        rack_tot_cnt,
        parking_bike_tot_cnt,
        shared,
        created_at,
        last_updated,
        is_deleted
    )
    VALUES (
        source.stationid,
        CAST(NULLIF(SPLIT_PART(source.stationname, '.', 1), '') AS INTEGER),
        TRIM(SPLIT_PART(source.stationname, '.', 2)),
        NULLIF(source.stationlatitude, '')::NUMERIC(10, 8),
        NULLIF(source.stationlongitude, '')::NUMERIC(11, 8),
        NULLIF(source.racktotcnt, '')::INTEGER,
        NULLIF(source.parkingbiketotcnt, '')::INTEGER,
        NULLIF(source.shared, '')::INTEGER,
        CURRENT_TIMESTAMP,
        CURRENT_TIMESTAMP,
        FALSE
    );
-- =======================================================================
-- [2단계] DW 소프트 딜리트 (Soft Delete)
--   - 오늘 들어온 ODS 목록에 없어진 대여소는 삭제 처리 (is_deleted = TRUE)
-- =======================================================================
UPDATE {target_table} AS target
SET is_deleted = TRUE,
    last_updated = CURRENT_TIMESTAMP
WHERE target.is_deleted = FALSE
  AND target.station_cd NOT IN (
      SELECT stationid FROM {source_table}
  );