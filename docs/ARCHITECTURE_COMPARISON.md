# 서울시 공공자전거 데이터 파이프라인 아키텍처 비교 분석 (V1 vs V2)

## 1. 개요 (Overview)

본 문서는 서울시 공공자전거(따릉이) 수집·적재 파이프라인을 기존 **RDBMS 중심 ETL(V1)** 방식에서 **S3 메달리온 데이터 레이크하우스(V2)** 아키텍처로 전환하며 검증한 기술적 차이점과 설계 의도를 기록한 문서입니다.

---

## 2. 아키텍처 비교 요약

| 항목 | V1: RDBMS 중심 ETL (Legacy) | V2: S3 메달리온 레이크하우스 (Modern) |
| :--- | :--- | :--- |
| **파이프라인 흐름** | API ➔ PostgreSQL ODS ➔ PostgreSQL DW | API ➔ S3 Bronze ➔ S3 Silver ➔ DB Serving |
| **원천 데이터 보존** | 원천 보존 안 됨 (Truncate 후 덮어쓰기) | **S3 Bronze 레이어에 Raw Parquet 영구 보존** |
| **변환 연산 주체** | RDBMS (PostgreSQL SQL 쿼리) | **인메모리 데이터 엔진 (Polars / PyArrow)** |
| **적재/멱등성 방식** | ODS 테이블 전체 `TRUNCATE` 후 Full Insert | **파티션 덮어쓰기 (Partition Overwrite) & 증분 적재** |
| **확장성 및 비용** | 데이터 증가 시 DB Compute/Storage 비용 급증 | 저렴한 S3 스토리지 활용 + DB 부하 최소화 |
| **처리 엔진 특성** | DB I/O 병목 발생 가능성 높음 | PyArrow OOM 방지 스트리밍 분사 + Polars Lazy Scan |

---

## 3. 파이프라인 상세 구현 비교

### 3.1 V1: RDBMS 중심 ETL 파이프라인

* **처리 흐름:** API 호출 ➔ Python Memory ➔ PostgreSQL ODS (`TRUNCATE`) ➔ DW SQL 가공
* **주요 문제점:**
  1. **원천 데이터 유실:** API 응답 원본이 DB에 드롭/덮어씌워져 과거 시점 재처리(Re-run) 불가능.
  2. **DB 연산 부하:** 집계 및 정제 로직이 DB 내부 SQL로 실행되어 데이터량 증가 시 DB CPU/RAM 사용량 폭증.
  3. **Full Refresh 한계:** 매번 ODS 전체를 비우고 다시 부어 넣는 구조로 인해 데이터가 쌓일수록 이관 시간 비선형적 증가.

### 3.2 V2: S3 메달리온 아키텍처 ELT 파이프라인

* **처리 흐름:** API ➔ **S3 Bronze (Raw)** ➔ **S3 Silver (Cleaned)** ➔ **S3 Gold / DB ODS (Serving)**
* **핵심 개선 사항:**
  1. **배치 파티션 멱등성 (Idempotency):**
     * S3 경로: `s3://<bucket>/bronze/seoul_public_bike/<service_name>/year=YYYY/month=MM/day=DD/`
     * 동일 날짜 재실행 시 전체를 지우지 않고 **해당 일자 파티션 폴더만 덮어쓰기(Overwrite)**하여 중복 적재 방지.
  2. **OOM(Out Of Memory) 방지 스트리밍:**
     * PyArrow `ParquetWriter`와 `MEMORY_FLUSH_LIMIT` 버퍼를 활용해 메모리 초과 없이 S3 분사 적재.
  3. **Polars Partition Pruning 적용:**
     * `pl.scan_parquet()` 및 `.filter()` 조건절 연동으로 S3 전체 스캔을 방지하고 **해당 배치 일자 파케트 파일만 핀포인트 로드**.

### 3.3 V3: Airflow 기반 배치 오케스트레이션 및 워크플로우 관리
---

## 4. 데이터 파티셔닝 및 저장 전략

### 4.1 S3 버킷 레이어링 규칙

```text
s3://my-datalake-bucket/
├── bronze/                      # [Raw Zone] API 원본 데이터를 Hive 파티션 구조로 저장
│   └── seoul_public_bike/
│       ├── tbCycleRentUseDayInfo/   # 일별 요약 (Fact Daily)
│       │   └── year=2026/month=08/day=07/data.parquet
│       └── tbCycleRentData/         # 시간별 상세 (Fact Hourly)
│           └── year=2026/month=08/day=07/data.parquet
│
├── silver/                      # [Cleaned Zone] 스키마 통일 및 타입 변환 데이터
└── gold/                        # [Aggregated Zone] 비즈니스 마트 데이터
