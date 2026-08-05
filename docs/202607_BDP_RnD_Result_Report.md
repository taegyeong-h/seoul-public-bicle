# [BDP 내부 R&D] Parquet 기반 DataLake 데이터 적재 파이프라인 구축

**과제명:** (본사) BDP 내부 R&D - Parquet 활용 DataLake 적재 파이프라인 구축  
**작성자:** 홍태경 (BDP팀)  
**최종 점검일:** 2026년 7월 31일  

---

## 1. R&D 개요 및 검증 목적

### 1) 연구 배경
* 기존에는 대용량 원본 데이터를 DB에 직접 적재해왔으나, 데이터 누적으로 인한 **DB 스토리지 용량 고갈 및 저장 비용 부담**이 지속적으로 발생하였습니다.
* 최근 데이터 분석 및 인프라 환경에서는 DB 대신 **Parquet 파일 포맷 기반의 저비용·고효율 DataLake를 직접 데이터 소스로 활용하는 추세**가 증가하고 있습니다.
* 이에 따라 공공 API 대용량 데이터를 활용하여 **Parquet 및 DataLake 기반 데이터 적재 방식의 성능, 비용, 효율성을 기술적으로 검증**하고자 합니다.

### 2) 검증 목적
본 R&D는 대용량 트랜잭션 및 마스터 데이터를 활용하여 **[원천 시스템 ➔ DataLake(Parquet) ➔ DB]**로 이어지는 파이프라인을 구축하고, 다음 3가지 핵심 요소를 실증합니다:

* **스토리지 및 비용 절감:** DB 직접 적재 방식 대비, 압축률이 높은 **Parquet 파일 포맷과 저비용 DataLake를 결합하여 저장 용량 및 인프라 비용 대폭 절감**
* **수집 및 적재 안정성:** 수집과 정제 단계 사이를 완충하여 **대용량 데이터 수집 시 발생하는 메모리 과부하를 방지**하고 DB 직접 적재 부하 차단
* **DataLake 중심의 수집 유연성:** 원천 데이터 항목(컬럼)이 추가되더라도 **DataLake 적재 단계에서 파이프라인 중단 없이 원본 데이터를 안전하게 보존**하는 기반 확보

---

##  2. 데이터 파이프라인 아키텍처

본 R&D 과제는 원천 데이터를 **DataLake(Parquet)에 1차 보관**한 후, **DB(ODS/DW)로 단계별 이관 및 집계**하도록 파이프라인을 구축하였습니다.

```mermaid
graph LR
    API["원천 시스템<br/>(Open API)"] -->|"1. Parquet 변환 적재"| S3[("DataLake<br/>(Parquet 원본 보관)")]
    S3 -->|"2. 최신 데이터 이관"| ODS[("PostgreSQL ODS<br/>(임시 원천 테이블)")]
    ODS -->|"3. 집계 마트 생성"| DW[("PostgreSQL DW/DM<br/>(분석 집계 마트)")]

    style API fill:#e1f5fe,stroke:#0288d1,stroke-width:2px,color:#000000
    style S3 fill:#e8f5e9,stroke:#388e3c,stroke-width:2px,color:#000000
    style ODS fill:#f3e5f5,stroke:#7b1fa2,stroke-width:2px,color:#000000
    style DW fill:#f3e5f5,stroke:#7b1fa2,stroke-width:2px,color:#000000
