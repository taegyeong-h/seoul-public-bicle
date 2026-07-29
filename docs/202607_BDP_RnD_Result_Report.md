# [BDP 내부 R&D] S3 DataLake 기반 서울자전거 데이터 적재 파이프라인 구축 및 기술 검증 보고서

> **과제명:** (본사) BDP 내부 R&D - Parquet 활용 S3 데이터 적재 파이프라인 구축  
> **담당자:** 홍태경 (BDP팀)  
> **최종 점검일:** 2026년 7월 31일

---

## 1. R&D 개요 및 검증 목적 (Background & Purpose)

### 1) 연구 배경 (Background)
* 기존 데이터 아키텍처는 원천 시스템(운영 DB 등)에서 추출한 대용량 원본 데이터를 **RDBMS(PostgreSQL ODS/DW)**에 직접 적재하는 방식을 취해왔습니다.
* 그러나 데이터 볼륨이 기하급수적으로 증가함에 따라 아래와 같은 아키텍처적 한계가 발생하였습니다:
  * **RDBMS의 고비용 스토리지 한계** (디스크 비용 증가)
  * **경직된 스키마로 인한 과거 데이터 재가공(Backfill)의 어려움**
* 이에 따라 **DataLake(S3 + Parquet)를 중간 랜딩 존(Landing Zone)**으로 도입하는 아키텍처의 타당성을 기술적으로 검증하고자 합니다.

---

### 2) 검증 목적 (Purpose)
본 R&D는 2025년 서울시 공공자전거(따릉이) 트랜잭션(Fact) 및 디멘전(Dim) 과거 데이터를 활용하여 **[원천 시스템 ➔ S3(Parquet) DataLake ➔ PostgreSQL(DW/DM)]**으로 이어지는 파이프라인을 구축하고, 다음 3가지 핵심 요소를 실증합니다.

* **① 인프라 비용 및 스토리지 효율성:** 열 지향(Columnar) 포맷인 Parquet와 저비용 객체 스토리지(S3)를 결합하여, 기존 RDBMS ODS 대비 압도적인 스토리지 절감 효과 입증.
* **② 완충 지대(Decoupling) 기반의 부하 격리:** S3를 수집과 정제 사이의 완충 지대로 두어, 원천 시스템의 추출(Extract) 부하와 DW의 적재(Load) 부하를 완벽히 분리.
* **③ 데이터 불변성(Immutability) 및 재가공성(Backfill):** 원천 데이터를 스키마 종속성 없이 S3에 불변의 파일 형태로 영구 보존하여, 향후 DW/DM 로직 변경 시에도 안전하고 유연한 과거 데이터 재적재 기반 확보.

---

##  2. 데이터 파이프라인 아키텍처 (Data Architecture)

본 R&D 과제는 데이터 처리 방식에 따라 **[Fact(트랜잭션) 파이프라인]**과 **[Dimension(마스터) 파이프라인]**으로 이원화하여 구축하였습니다.

### 1) Fact (트랜잭션) 데이터 파이프라인
* **S3 적재:** API 호출 시 파이썬 제너레이터(`yield`)를 활용해 **5만 건 단위로 데이터를 분할 적재**하며, **`fact/service_name/year=YYYY/month=MM/day=DD/data.parquet`** Hive 파티션 구조로 저장.
* **ODS 적재:** `SQLAlchemy` 라이브러리를 통해 ODS 테이블을 `TRUNCATE`한 후 데이터를 적재.
* **DW/DM 적재:** 재실행 멱등성을 위해 지정 기간 삭제 후 적재 (`DELETE FROM dw WHERE ...` ➔ `INSERT INTO ... SELECT`).

```mermaid
graph LR
    API["서울시 Fact API<br/>(2025 대여이력)"] -->|"제너레이터(yield)<br/>5만 건 단위 처리"| S3[("S3 DataLake<br/>fact/service_name/yyyy/mm/dd")]
    S3 -->|"SQLAlchemy 활용<br/>1. TRUNCATE  2. 적재"| ODS[("PostgreSQL ODS<br/>(Fact 원천 테이블)")]
    ODS -->|"1. DELETE (start~end)<br/>2. INSERT INTO ... SELECT"| DW[("PostgreSQL DW/DM<br/>(Fact 집계 마트)")]

    style API fill:#e1f5fe,stroke:#0288d1,stroke-width:2px,color:#000000
    style S3 fill:#e8f5e9,stroke:#388e3c,stroke-width:2px,color:#000000
    style ODS fill:#f3e5f5,stroke:#7b1fa2,stroke-width:2px,color:#000000
    style DW fill:#f3e5f5,stroke:#7b1fa2,stroke-width:2px,color:#000000
```

---

### 2) Dimension (마스터) 데이터 파이프라인
* **S3 적재:** API 호출 후 **모든 행을 파이썬 리스트(List)에 담아**, **`dim/service_name/snapshot_dt=YYYY-MM-DD/bikeList.parquet`** 파티션 구조로 저장.
* **ODS 적재:** `SQLAlchemy` 라이브러리를 통해 ODS 테이블을 `TRUNCATE`한 후 데이터를 적재.
* **DW/DM 적재:** 최신 대여소 마스터 반영을 위한 `MERGE INTO ... USING (SELECT ... FROM ODS)` 구문 수행.

```mermaid
graph LR
    API["서울시 Dim API<br/>(대여소 마스터)"] -->|"전체 행 List 수집"| S3[("S3 DataLake<br/>dim/service_name/snapshot_dt")]
    S3 -->|"SQLAlchemy 활용<br/>1. TRUNCATE  2. 적재"| ODS[("PostgreSQL ODS<br/>(Dim 원천 테이블)")]
    ODS -->|"MERGE INTO ... USING<br/>(SELECT ... FROM ODS)"| DW[("PostgreSQL DW/DM<br/>(Dim 마스터 마트)")]

    style API fill:#e1f5fe,stroke:#0288d1,stroke-width:2px,color:#000000
    style S3 fill:#e8f5e9,stroke:#388e3c,stroke-width:2px,color:#000000
    style ODS fill:#f3e5f5,stroke:#7b1fa2,stroke-width:2px,color:#000000
    style DW fill:#f3e5f5,stroke:#7b1fa2,stroke-width:2px,color:#000000
```

---
## 3. 주요 R&D 구축 및 기술 검증 성과 (Key Deliverables)

### Dimension & Fact 이원화 수집 엔진 구축
* **Dimension (`bikeList`):** 대여소 마스터 정보를 수집하여 전체 행을 파이썬 리스트(List)에 담은 후, 추출일자 기준 스냅샷 파티션(`dim/service_name/snapshot_dt=YYYY-MM-DD`) 구조로 S3에 Parquet 파일 적재.
* **Daily Fact (`tbCycleRentUseDayInfo`):** 서울시 API 제한 규격인 1,000건 단위로 파이썬 제너레이터(`yield`) 스트리밍 수집을 수행하며, 메모리 버퍼에 5만 건 누적 시 S3 Parquet 파일로 분할 플러시(Flush) 적재.

### PyArrow 기반 메모리 방어선 구축 (OOM 차단)
* 1,000건 단위 제너레이터 수집과 5만 건 버퍼링(`MEMORY_FLUSH_LIMIT = 50,000`) 구조를 결합하여, 서버 RAM 상주 메모리를 최소화하고 대용량 과거 데이터 연속 수집 시 OOM(Out of Memory) 발생을 완벽 차단.

### 표준 Hive 파티셔닝 구조 및 경로 스위칭 확장성 확보
* `fact/service_name/year=YYYY/month=MM/day=DD` 및 `dim/service_name/snapshot_dt=YYYY-MM-DD` 표준 파티션 구조 적용.
* `pyarrow.fs.FileSystem`을 활용하여 **로컬 디렉터리와 AWS S3 경로를 단일 코드로 유연하게 스위칭**할 수 있는 아키텍처 구현.

### 현대적 패키지 관리 및 설정 중앙 집중화 (Poetry & dev.toml)
* **의존성 및 개발 환경 관리 (Poetry 도입):** OS 및 실행 환경에 따른 라이브러리 명칭 및 버전 불일치 문제를 해결하고자 `Poetry`(`pyproject.toml`)를 도입하여, 어떤 환경에서든 일관되고 동일한 패키지 의존성을 보장.
* **설정 중앙 집중화 (`config/dev.toml`):** API Key, Base URL, 엔드포인트 등 주요 환경 설정을 `config/dev.toml` 하나로 일원화하여 코드