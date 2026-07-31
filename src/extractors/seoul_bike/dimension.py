from pathlib import Path
import tomllib
from utils.config import load_config
from common.source import fetch_api_json

config = load_config()
BASE_URL = config["seoul_api_global"]["base_url"]
API_KEY = config["seoul_api_global"]["api_key"]


def fetch_seoul_dimension(service_name: str) -> list:
    """서울시 따릉이 기준 데이터"""
    all_rows = []
    start_index = 1
    page_size = 1000

    print(f"[Dimension] {service_name} 수집 시작")

    while True:
        end_index = start_index + page_size - 1
        url = f"{BASE_URL}/{API_KEY}/json/{service_name}/{start_index}/{end_index}"

        data = fetch_api_json(url)
        if not data:
            print(f" API 요청 실패")
            break

        if "RESULT" in data:
            print(f" API 서버에서 에러를 반환했습니다. 에러 내용: {data['RESULT']}")
            break

        service_key = list(data.keys())[0]
        result_body = data[service_key]

        # result_body가 딕셔너리({}) 형태가 아니면 에러 로그 찍고 루프 탈출!
        if not isinstance(result_body, dict):
            print(f" result_body가 딕셔너리 구조가 아닙니다 ")
            break
        # 키가 없어도 터지지 않게 .get() 사용
        total_count = int(result_body.get("list_total_count", 0))
        rows = result_body.get("row", [])

        # 가져온 rows 리스트가 비어있으면 루프 탈출!
        if not rows:
            print(f" 'row' 키 안의 데이터 리스트가 비어있습니다.")
            break

        # extend를 사용해서 1차원 리스트로 알맹이만 평평하게(Flatten) 합침
        all_rows.extend(rows)

        # 요청한 페이지 크기(예: 1,000개)보다 적게 들어왔다면 "마지막 페이지"라는 뜻이므로 완료!
        if len(rows) < page_size:
            break

        start_index += page_size # 1 , 1001 , 2001, 3001

    print(f"디멘전 수집 완료: 총 {len(all_rows)}개 행\n")
    return all_rows