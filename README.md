# 서울시 공공자전거(따릉이) 데이터 수집 및 정제 파이프라인

> [!Note]
> **주의 사항:** 본 서브 프로젝트는 데이터 처리 속도 최적화를 위해 **Python 3.14** 및 **Polars** 라이브러리를 사용합니다. 반드시 `src/notebook/seoul-public-bike` 폴더 내에서 Poetry 가상환경을 활성화한 후 실행해야 합니다.


## 🎯 프로젝트 목표
Polars 및 Serverless Lakehouse(Apache Iceberg, AWS Athena) 기술을 활용하여 1시간 단위 미니배치 ELT 파이프라인을 구축함으로써, 대용량 트랜잭션 데이터 처리 역량 확보 및 $0에 가까운 비용 효율적 데이터 엔지니어링 실현을 목표로 합니다.

---
## 프로젝트 개요
본 프로젝트는 서울시 공공자전거(따릉이)의 대여소 마스터 정보 및 초 단위 대여이력 트랜잭션 데이터를 **1시간 단위 미니배치(Near Real-Time)**로 수집하여, **AWS S3, Apache Iceberg, AWS Athena** 기반의 **Serverless Data Lakehouse (Bronze ➔ Silver ➔ Gold)** 파이프라인을 구축하는 **준실시간 ELT 시스템**입니다.

기존의 전통적인 RDBMS(PostgreSQL) DW 구조에서 벗어나, **S3 저장소 자체를 데이터 웨어하우스로 활용하는 메달리온(Medallion) 아키텍처**를 채택하였습니다. 이를 통해 비싼 DB 인프라 유지 비용을 $0에 가깝게 절감하면서도, 데이터 트랜잭션(ACID) 보장 및 1시간 단위 멱등성 정제를 수행하여 분석계 및 BI 시스템에 정형화된 데이터 마트를 안정적으로 공급하는 것을 목표로 합니다.

- **데이터 소스:**
  - 마스터 데이터 (Dim): [서울시 공공자전거 따릉이 실시간 대여정보](https://data.seoul.go.kr/dataList/OA-15493/A/1/datasetView.do) `(SCD Type 1 - 덮어쓰기 방식 적용)`
  - 트랜잭션 데이터 (Fact - 준실시간): [서울시 공공자전거 따릉이 대여이력 정보](https://data.seoul.go.kr/dataList/OA-15182/F/1/datasetView.do) `(초 단위 발생 데이터)`
  - 트랜잭션 데이터 (Fact - 일별배치): [서울시 공공자전거 이용정보(일별)](https://data.seoul.go.kr/dataList/OA-15246/F/1/datasetView.do) `(일 단위 요약 데이터)`
- **RAW 저장소 (Bronze Layer):** AWS S3 RAW 버킷 (`year/month/day/hour` 시간 파티션 기반 Parquet 적재)
- **Lakehouse DW (Silver / Gold Layer):** AWS S3 + Apache Iceberg (AWS Glue Data Catalog 기반 메타데이터 관리)
- **쿼리 및 변환 엔진:** AWS Athena (SQL 기반 `MERGE INTO` 멱등성 적재 및 집계)
- **최종 목적지:** AWS Athena 다이렉트 커넥터 연동 (BI 대시보드 / 분석계)
---

## 데이터 파이프라인 흐름 (Data Flow)
본 파이프라인은 원천 데이터 수집부터 최종 분석용 데이터 마트 생성까지 총 4단계 메달리온(Medallion) 레이어로 흐릅니다.

1. **Collect & Stage (Bronze Layer - RAW):** 
   - **Polars** 라이브러리의 초고속 메모리 및 지연 연산(Lazy Evaluation)을 활용하여 API/원천 데이터를 수집·정제하고, 압축률이 높은 Parquet 포맷으로 변환하여 AWS S3 RAW 버킷(`year/month/day/hour/`)에 1시간 단위 미니배치로 적재합니다.
2. **ODS (Silver Layer - Iceberg ODS):** 
   - S3 RAW에 적재된 Parquet 데이터를 **AWS Athena**로 스캔하고, **Apache Iceberg** 테이블 포맷상에서 `MERGE INTO` SQL 문으로 시간 범위 멱등성(`>=` AND `<`)을 보장하며 준실시간으로 중복 없이 병합 적재합니다.
3. **DW (Gold Layer - Iceberg DW):** 
   - ODS의 이력 및 트랜잭션 데이터를 비즈니스 규칙에 맞게 정제 및 결합하여, 통합 데이터 저장소(DW) 형태의 Iceberg 테이블로 구축합니다.
4. **DM (Data Mart & BI):** 
   - 최종 분석 및 대시보드에 즉시 활용 가능하도록 요약·집계된 완제품 데이터 마트(DM)를 생성하며, **AWS Athena 다이렉트 커넥터**를 연동하여 $0의 인프라 비용으로 실시간 지표 조회를 수행합니다.

---

## 개발 환경 및 기술 스택
다른 팀원들과의 가상환경 충돌을 방지하기 위해 **본 서브 디렉토리는 독립된 환경(Poetry)**으로 관리됩니다.

- **Language:** Python `3.14`
- **Data Processing Engine:** Polars
- **Storage & Table Format:** AWS S3, Apache Parquet, Apache Iceberg
- **Catalog & Query Engine:** AWS Glue Data Catalog, AWS Athena
- **AWS Integration:** `boto3`, `pyathena`
- **Environment Manager:** Poetry

---

## 🔮 Future Roadmap (향후 고도화 계획)
본 프로젝트는 현재(26-07-28) 단일 파이썬 스크립트 기반의 1시간 단위 수동/미니배치(Near Real-Time) 파이프라인으로 구현되어 있으며, 향후 아래와 같이 단계별로 시스템을 자동화 및 고도화할 예정입니다.

1. **파이프라인 오케스트레이션 자동화 (Orchestration):**
   - **Apache Airflow** (또는 AWS MWAA) / **AWS EventBridge + Lambda**를 도입하여 1시간마다 API 수집 ➔ S3 RAW 적재 ➔ Athena Iceberg MERGE 쿼리 실행까지 이어지는 작업 흐름(DAG) 완전 자동화
2. **데이터 품질 검증 (Data Quality):**
   - **Great Expectations** 또는 **PyIceberg** 기반의 스키마 검증 및 Null 값 방어 로직 추가
3. **모니터링 및 알림 (Alerting):**
   - 수집 실패 및 데이터 누락 발생 시 Slack/Discord 알림 연동
