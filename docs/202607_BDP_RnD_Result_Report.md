# [BDP 내부 R&D] S3 DataLake 기반 서울자전거 데이터 적재 파이프라인 구축 및 기술 검증 보고서

> **과제명:** (본사) BDP 내부 R&D - Parquet 활용 S3 데이터 적재 파이프라인 구축  
  > **작성자:** 홍태경 (BDP팀)  
> **최종 점검일:** 2026년 7월 31일

---

## 1. R&D 개요 및 검증 목적

### 1) 연구 배경
* 기존 데이터 아키텍처는 원천 시스템(운영 DB 등)에서 추출한 대용량 원본 데이터를 **RDBMS(PostgreSQL ODS/DW)**에 직접 적재하는 방식을 취해왔습니다.

  그러나 데이터 볼륨이 기하급수적으로 증가함에 따라 아래와 같은 아키텍처적 한계가 발생하였습니다:
  * 대용량 원본 데이터를 로컬 RDBMS에 모두 적재함에 따라 발생하는 물리적 SSD 스토리지 용량 한계 및 증설 부담
  * 원천 데이터 구조가 변경되었을 때, 기존 DB의 과거 데이터까지 함께 수정하기 어려운 한계
* 이에 따라 **DataLake(S3 + Parquet)를 중간 랜딩 존(Landing Zone)** 으로 도입하는 아키텍처의 타당성을 기술적으로 검증하고자 합니다.

---

### 2) 검증 목적 (Purpose)

본 R&D는 서울시 공공자전거 트랜잭션(Fact) 및 디멘전(Dim) 데이터를 활용하여 **[원천 API ➔ S3(Parquet) Data Lake ➔ PostgreSQL(Staging/DW)]**으로 이어지는 파이프라인을 구축하고, 다음 3가지 핵심 요소를 실증합니다:

* **스토리지 및 비용 효율성:** 열 지향(Columnar) Parquet 포맷과 저비용 S3를 결합하여, 기존 RDBMS 직접 적재 대비 데이터 저장용량 및 인프라 부담 대폭 절감
* **시스템 간 부하 격리(Decoupling):** S3를 수집과 정제 사이의 완충 지대(Landing Zone)로 두어, 원천 시스템 추출 부하와 DB 적재 부하를 완벽히 분리
* **데이터 불변성 및 재가공성(Backfill):** 원천 데이터를 S3에 불변(Immutable) 파일 형태로 영구 보존하여, 향후 로직 변경 시에도 안전하고 유연한 과거 데이터 재적재 기반 확보

---

##  2. 데이터 파이프라인 아키텍처 (Data Architecture)

본 R&D 과제는 데이터 처리 방식에 따라 **[Fact(트랜잭션) 파이프라인]**과 **[Dimension(마스터) 파이프라인]**으로 이원화하여 구축하였습니다.

### 1) Fact (트랜잭션) 데이터 파이프라인
* **S3 적재:** API 호출 시 파이썬 제너레이터(`yield`)를 활용해 **5만 건 단위로 데이터를 분할 적재**하며, **`fact/service_name/year=YYYY/month=MM/day=DD/data.parquet`** Hive 파티션 구조로 저장.
* **ODS 적재:** `SQLAlchemy` 라이브러리를 통해 ODS 테이블을 `TRUNCATE`한 후 데이터를 적재.
* **DW/DM 적재:** 재실행 멱등성을 위해 지정 기간 삭제 후 적재 (`DELETE FROM dw WHERE ...` ➔ `INSERT INTO ... SELECT`).

```mermaid
graph LR
    API["서울시 Fact API<br/>(2025 대여이력)"] -->|"1. 지정 기간(start~end) 추출<br/>2. 5만 건 단위 Parquet 분할 적재"| S3[("S3 DataLake<br/>fact/service_name/yyyy/mm/dd")]
    S3 -->|"SQLAlchemy 활용<br/>1. TRUNCATE Table<br/>2. ODS 적재"| ODS[("PostgreSQL ODS<br/>(Fact 원천 테이블)")]
    ODS -->|"1. DELETE (start~end)<br/>2. INSERT INTO ... SELECT"| DW[("PostgreSQL DW/DM<br/>(Fact 집계 마트)")]

    style API fill:#e1f5fe,stroke:#0288d1,stroke-width:2px,color:#000000
    style S3 fill:#e8f5e9,stroke:#388e3c,stroke-width:2px,color:#000000
    style ODS fill:#f3e5f5,stroke:#7b1fa2,stroke-width:2px,color:#000000
    style DW fill:#f3e5f5,stroke:#7b1fa2,stroke-width:2px,color:#000000
```

---

### 2) Dimension (마스터) 데이터 파이프라인

* **S3 적재:** API 호출을 통해 대여소 마스터 **전체 행을 수집하여 Parquet 포맷으로 변환**, `dim/service_name/snapshot_dt=YYYY-MM-DD/bikeList.parquet` 스냅샷 구조로 저장.
* **ODS 적재:** SQLAlchemy를 통해 ODS 테이블을 **TRUNCATE 한 후, 최신 스냅샷 데이터를 ODS로 적재**.
* **DW/DM 적재:** 최신 마스터 데이터 동기화 및 변경 사항 갱신을 위해 **`MERGE INTO ... USING (SELECT ... FROM ODS)`** 구문 수행.

```mermaid
graph LR
    API["서울시 Dim API<br/>(대여소 마스터)"] -->|"전체 행 수집 후<br/>Parquet 변환 적재"| S3[("S3 DataLake<br/>dim/service_name/snapshot_dt")]
    S3 -->|"SQLAlchemy 활용<br/>1. TRUNCATE Table <br/>2. ODS 적재"| ODS[("PostgreSQL ODS<br/>(Dim 원천 테이블)")]
    ODS -->|"MERGE INTO ... USING<br/>(SELECT ... FROM ODS)"| DW[("PostgreSQL DW/DM<br/>(Dim 마스터 마트)")]

    style API fill:#e1f5fe,stroke:#0288d1,stroke-width:2px,color:#000000
    style S3 fill:#e8f5e9,stroke:#388e3c,stroke-width:2px,color:#000000
    style ODS fill:#f3e5f5,stroke:#7b1fa2,stroke-width:2px,color:#000000
    style DW fill:#f3e5f5,stroke:#7b1fa2,stroke-width:2px,color:#000000
```

