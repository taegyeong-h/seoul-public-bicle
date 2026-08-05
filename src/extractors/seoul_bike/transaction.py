from datetime import datetime, timedelta

from common.extract_source import fetch_api_json
from collections.abc import Iterator
import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

MEMORY_FLUSH_LIMIT = 50000

def extract_fact_chunks(service_name: str,
                        rent_dt: str,
                        base_url: str,
                        api_key: str,
                        rent_hr: int | None = None
) -> Iterator[list[dict]]:
    """데일리 배치"""
    start_index = 1
    api_page_size = 1000
    while True:
        end_index = start_index + api_page_size -1
        if rent_hr is not None:
            url = f"{base_url}/{api_key}/json/{service_name}/{start_index}/{end_index}/{rent_dt}/{rent_hr}"
        else:
            url = f"{base_url}/{api_key}/json/{service_name}/{start_index}/{end_index}/{rent_dt}"
        data = fetch_api_json(url)
        if not data:
            print(f" API 요청 실패")
            break

        root_key = list(data.keys())[0]
        if root_key == "RESULT":
            print(f" API 서버에서 에러를 반환했습니다. 에러 내용: {data['RESULT']}")
            break

        result_body = data[root_key]

        # result_body가 딕셔너리({}) 형태가 아니면 에러 로그 찍고 루프 탈출!
        if not isinstance(result_body, dict):
            print(f" [응답 이상] {rent_dt} {rent_hr}시 (Start Index: {start_index}) - 정상 딕셔너리가 아닙니다.")
            break

        total_count = int(result_body.get("list_total_count", 0))
        rows = result_body.get("row", [])      # 누적 방식인 (append, extend)가 아닌, '='을 넣어 새로운 리스트에 rows라는 변수에 덮어씀

        if not rows:
            print(f" 'row' 키 안의 데이터 리스트가 비어있습니다.")
            break

        yield rows # API 1페이지를 호출해서 가져온 1,000개짜리 리스트(rows) 1개의 청크 데이터를 반환


      # total_count가 정상적으로 갖고 있고, 이미 끝날때까지 모두 요청했을 때
        if total_count > 0 and end_index >= total_count:  #
            break
        start_index += api_page_size



def load_daily_fact_to_s3(
    service_name: str,
    start_date: str,
    end_date: str,
    base_path: str,
    base_url: str,
    api_key: str,
):
    """
    S3/로컬 파티션에 Parquet 파일로 밀어 넣는 파이프라인 독립 함수
    PyArrow Low-Level 메모리 제어 + S3 스트리밍 + 5만 건 단위 메모리 방어선(Flush) 전송 프로토콜
    """
    # 해당 경로가 "s3://my-bucket/..." 또는 "D:/workspace/..." 인지 파이썬이 스스로 알아채extract_fact_chunks게 만드는 FileSystem 드라이버 객체
    # boto3와 달리 AWS_ACCESS_KEY_ID가 없기에, os.enviro을 넣어줘야 한다
    result = pafs.FileSystem.from_uri(base_path) # URI 문자열("s3://...")을 재료로 써서 FileSystem 드라이버 객체를 만들어라!" (S3FileSystem, "my-bucket/fact")
    fs = result[0]  # S3FileSystem         반환값:  <pyarrow._fs.S3FileSystem object at 0x0000021A58D8C3F0>,
    clean_path = result[1] # "my-bucket/fact"

    # 시작일부터 종료일까지의 'YYYYMMDD' 타겟 날짜 리스트 선행 빌드
    start_dt = datetime.strptime(start_date, "%Y-%m-%d")
    end_dt = datetime.strptime(end_date, "%Y-%m-%d")

    date_list = []
    curr_dt = start_dt
    while curr_dt <= end_dt:
        date_list.append(curr_dt.strftime("%Y%m%d"))
        curr_dt += timedelta(days=1)

    print(f"\n [Fact Engine 가동] 기간: {start_date} ~ {end_date} ")

    # 날짜별 파티션 경로 생성
    for rent_dt in date_list:
        year, month, day = rent_dt[:4], rent_dt[4:6], rent_dt[6:]

        daily_total_rows = 0


        target_file_path = f"{clean_path}/{service_name}/year={year}/month={month}/day={day}/data.parquet"

        buffer_rows = []
        writer, stream = None, None

        # 모든 파일을 로컬 메모리(list)에 다 담아두고 한번에 저장하려 하면 OOM(Out of Memory)
        # API에서 1,000건씩 임시 바구니(buffer_rows)에 담아 5만개씩 목적지에 전송

        for rows_chunk in extract_fact_chunks(
                service_name=service_name,
                rent_dt=rent_dt,
                base_url=base_url,
                api_key=api_key):
            buffer_rows.extend(rows_chunk)

            # 2. 5만 건 임계치 도달 시 메모리가 터지기 전에 클라우드로 즉시 밀어내기 (Flush)
            if len(buffer_rows) >= MEMORY_FLUSH_LIMIT:
                """
                pa.Table : 파이썬 리스트(pylist)에 담긴 5만 건을, Parquet으로 저장할 수 있는 PyArrow 표
                오늘 이 파일에 쓰기(Write)를 '처음' 시작하는 거냐?"를 묻는 조건문
                """
                # 1) 파이썬 list를 pyarrow 테이블로 변환 (not 데이터프레임)
                batch_table = pa.Table.from_pylist(buffer_rows)
                # 2) [최초 1회만 실행] 파일 스트림과 Parquet Writer 객체 개설

                if writer is None: # "파케트 파일 생성기(writer)가 아직 만들어지지 않았냐? (오늘 파일 쓰기가 완전 처음이냐?)"를 묻는 조건문.
                    stream = fs.open_output_stream(target_file_path) # 파일 쓰기 빨대 꽂기 (I/O Stream)
                    writer = pq.ParquetWriter(stream, batch_table.schema) # 스키마 정보와 함께 쓰기 도구 생성

                # 3) 파일에 5만 건 즉시 기록 (Append)
                writer.write_table(batch_table)
                print(f" [Buffer Flush] {rent_dt} 일자 실시간 {len(buffer_rows)}행 스토리지 분사 완료.")
                # 4) 메모리 비우기 (OOM 방지 핵심!)
                daily_total_rows += len(buffer_rows)
                buffer_rows.clear()

        #  5만 건으로 딱 떨어지지 않고 남은 데이터 (예: 12,340건) 마저 적재
        if buffer_rows:  # 루프가 끝났는데 바구니에 남은 데이터가 있다면 (예: 12,340건)
            batch_table = pa.Table.from_pylist(buffer_rows)  # 데이터프레임은

            # 만약 데이터가 총 5만 건도 안 되어서(예: 2만 건) 지연 생성이 안 되었다면 여기서 최초 개설!
            if writer is None:
                stream = fs.open_output_stream(target_file_path)
                writer = pq.ParquetWriter(stream, batch_table.schema)
            writer.write_table(batch_table) # 남은 찌꺼기 마저 기록

            daily_total_rows += len(buffer_rows)
            buffer_rows.clear()

        # 자원 반납 및 마감 (Close)
        if writer:
            writer.close() # Parquet 메타데이터(Footer)를 마무리 짓고 파일 닫기
        if stream:
            stream.close() # OS/네트워크 스트림 자원 완전히 해제
        print(f" {rent_dt} 일자 Parquet 데이터 적재 완료 (총 {daily_total_rows:,}행)")

    print("\n 모든 기간의 트랜잭션(Fact) 데이터 [Extract -> Load] 스트리밍 적재가 대성공으로 종료되었습니다.")


def load_hours_fact_to_s3(
        service_name: str,
        start_date: str,
        end_date: str,
        base_path: str,
        base_url: str,
        api_key: str,

):
    # 날짜 루프 (YYYY-MM-DD)
    #  └── 1~24시 루프 (hr in range(1, 25))
    #       └── API 호출 (tbCycleRentData)
    #       └── S3 적재 (year=YYYY/month=MM/day=DD/hour=HH/data.parquet)

    # 해당 경로가 "s3://my-bucket/..." 또는 "D:/workspace/..." 인지 파이썬이 스스로 알아채extract_fact_chunks게 만드는 FileSystem 드라이버 객체
    # boto3와 달리 AWS_ACCESS_KEY_ID가 없기에, os.enviro을 넣어줘야 한다
    result = pafs.FileSystem.from_uri(base_path)  # URI 문자열("s3://...")을 재료로 써서 FileSystem 드라이버 객체를 만들어라!" (S3FileSystem, "my-bucket/fact")
    fs = result[0]  # S3FileSystem                 반환값:  <pyarrow._fs.S3FileSystem object at 0x0000021A58D8C3F0>,
    clean_path = result[1]                         # "my-bucket/brown"

    # 시작일부터 종료일까지의 'YYYYMMDD' 타겟 날짜 리스트 선행 빌드
    start_dt = datetime.strptime(start_date, "%Y-%m-%d")
    end_dt = datetime.strptime(end_date, "%Y-%m-%d")

    date_list = []
    curr_dt = start_dt
    while curr_dt <= end_dt:
        date_list.append(curr_dt.strftime("%Y-%m-%d"))
        curr_dt += timedelta(days=1)

    print(f"\n 데이터발생 추출 기간: {start_date} ~ {end_date} ")

    # 날짜별 파티션 경로 생성
    for rent_dt in date_list:
        year, month, day = rent_dt.split("-") # "2022-10-01" -> "2022", "10", "01"

        daily_total_rows = 0

        for hr in range(0, 24): # (00시 ~ 23시 정밀 수집)
            hour_str = f"{hr:02d}" # S3 파티션용 ("00", "02" ... "23")

            target_file_path = f"{clean_path}/{service_name}/year={year}/month={month}/day={day}/hour={hour_str}/data.parquet"

            buffer_rows = []
            writer, stream = None, None

        # 모든 파일을 로컬 메모리(list)에 다 담아두고 한번에 저장하려 하면 OOM(Out of Memory)
        # API에서 1,000건씩 임시 바구니(buffer_rows)에 담아 5만개씩 목적지에 전송

            for rows_chunk in extract_fact_chunks(
                    service_name=service_name,
                    rent_dt=rent_dt,
                    base_url=base_url,
                    api_key=api_key,
                    rent_hr= hr,
            ):
                buffer_rows.extend(rows_chunk)

            # 2. 5만 건 임계치 도달 시 메모리가 터지기 전에 클라우드로 즉시 밀어내기 (Flush)
                if len(buffer_rows) >= MEMORY_FLUSH_LIMIT:
                    """
                    pa.Table : 파이썬 리스트(pylist)에 담긴 5만 건을, Parquet으로 저장할 수 있는 PyArrow 표
                    오늘 이 파일에 쓰기(Write)를 '처음' 시작하는 거냐?"를 묻는 조건문
                    """
                    # 1) 파이썬 list를 pyarrow 테이블로 변환 (not 데이터프레임)
                    batch_table = pa.Table.from_pylist(buffer_rows)
                    # 2) [최초 1회만 실행] 파일 스트림과 Parquet Writer 객체 개설

                    if writer is None:  # "파케트 파일 생성기(writer)가 아직 만들어지지 않았냐? (오늘 파일 쓰기가 완전 처음이냐?)"를 묻는 조건문.
                        stream = fs.open_output_stream(target_file_path)  # 파일 쓰기 빨대 꽂기 (I/O Stream)
                        writer = pq.ParquetWriter(stream, batch_table.schema)  # 스키마 정보와 함께 쓰기 도구 생성

                    # 3) 파일에 5만 건 즉시 기록 (Append)
                    writer.write_table(batch_table)
                    print(f" [Buffer Flush] {rent_dt} 일자 실시간 {len(buffer_rows)}행 스토리지 분사 완료.")
                    # 4) 메모리 비우기 (OOM 방지 핵심!)
                    daily_total_rows += len(buffer_rows)
                    buffer_rows.clear()

            #  5만 건으로 딱 떨어지지 않고 남은 데이터 (예: 12,340건) 마저 적재
            if buffer_rows:  # 루프가 끝났는데 바구니에 남은 데이터가 있다면 (예: 12,340건)
                batch_table = pa.Table.from_pylist(buffer_rows)  # 데이터프레임은

                # 만약 데이터가 총 5만 건도 안 되어서(예: 2만 건) 지연 생성이 안 되었다면 여기서 최초 개설!
                if writer is None:
                    stream = fs.open_output_stream(target_file_path)
                    writer = pq.ParquetWriter(stream, batch_table.schema)
                writer.write_table(batch_table)  # 남은 찌꺼기 마저 기록

                # 남은 행수 누적
                daily_total_rows += len(buffer_rows)
                buffer_rows.clear()

            # 자원 반납 및 마감 (Close)
            if writer:
                writer.close()  # Parquet 메타데이터(Footer)를 마무리 짓고 파일 닫기
            if stream:
                stream.close()  # OS/네트워크 스트림 자원 완전히 해제
        print(f" {rent_dt} 일자 Parquet 데이터 적재 완료 (총 {daily_total_rows:,}행)")

    print("\n 모든 기간의 트랜잭션(Fact) 데이터 [Extract -> Load] 스트리밍 적재가 대성공으로 종료되었습니다.")