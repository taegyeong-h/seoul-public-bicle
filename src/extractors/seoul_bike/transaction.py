from common.http_client import HttpClient

BASE_URL = "http://openapi.seoul.go.kr:8088"

def fetch_rent_daily_stream(api_key: str, rent_date: str, service_name: str = "tbCycleRentData"):
    """
    [1일 배치 전용] 특정 날짜(YYYYMMDD)의 대여 이력 전체 스트리밍 수집
    """
    client = HttpClient()
    start_idx, page_size = 1, 1000

    while True:
        end_idx = start_idx + page_size - 1
        # Daily API URL 구조: .../tbCycleRentData/1/1000/20260729
        url = f"{BASE_URL}/{api_key}/json/{service_name}/{start_idx}/{end_idx}/{rent_date}"

        data = client.get_json(url)
        if not data:
            break

        root_key = list(data.keys())[0]
        if root_key == "RESULT":
            break

        result_body = data[root_key]
        total_count = int(result_body.get("list_total_count", 0))
        rows = result_body.get("row", [])

        if not rows:
            break

        yield rows  # 1,000건 단위로 밖으로 분사!

        if end_idx >= total_count:
            break
        start_idx += page_size


def fetch_rent_hourly_stream(api_key: str, rent_date: str, rent_hour: str, service_name: str = "tbCycleRentData"):
    """
    [1시간 미니배치 전용] 특정 날짜(YYYYMMDD) + 시간(HH)의 대여 이력 스트리밍 수집
    """
    client = HttpClient()
    start_idx, page_size = 1, 1000

    while True:
        end_idx = start_idx + page_size - 1
        # Hourly API URL 구조: .../tbCycleRentData/1/1000/20260729/14 (뒤에 hour 파라미터 추가)
        url = f"{BASE_URL}/{api_key}/json/{service_name}/{start_idx}/{end_idx}/{rent_date}/{rent_hour}"

        data = client.get_json(url)
        if not data:
            break

        root_key = list(data.keys())[0]
        if root_key == "RESULT":
            break

        result_body = data[root_key]
        total_count = int(result_body.get("list_total_count", 0))
        rows = result_body.get("row", [])

        if not rows:
            break

        yield rows  # 1,000건 단위로 밖으로 분사!

        if end_idx >= total_count:
            break
        start_idx += page_size