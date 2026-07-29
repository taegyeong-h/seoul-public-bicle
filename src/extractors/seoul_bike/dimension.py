from common.http_client import HttpClient

BASE_URL = "http://openapi.seoul.go.kr:8088"

def fetch_station_dimension(api_key: str, service_name: str = "tbCycleStationInfo") -> list:
    """서울시 따릉이 대여소 마스터(Dimension) 전체 수집"""
    client = HttpClient()
    all_rows = []
    start_idx, page_size = 1, 1000

    print(f"🚀 [Dimension] {service_name} 수집 시작")
    while True:
        end_idx = start_idx + page_size - 1
        url = f"{BASE_URL}/{api_key}/json/{service_name}/{start_idx}/{end_idx}"

        data = client.get_json(url)
        if not data or "RESULT" in data:
            break

        actual_key = list(data.keys())[0]
        result_body = data[actual_key]
        rows = result_body.get("row", [])

        if not rows:
            break

        all_rows.extend(rows)
        if len(rows) < page_size:
            break
        start_idx += page_size

    print(f"✅ 디멘전 수집 완료: 총 {len(all_rows)}개 행\n")
    return all_rows