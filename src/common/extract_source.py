import time
import requests


def fetch_api_json(url: str) -> dict:
    """
    외부 API의 순간 장애에 대응하기 위해 지수 백오프 기반 3회 재시도
    """
    max_retries = 3
    backoff_factor = 2

    for attempt in range(max_retries): # 0,1,2
        try:
            response = requests.get(url, timeout=10)
            response.raise_for_status() # 2xx(성공) 통과 4xx / 5xx 예외를 발생시켜 except 블록으로 이동
            return response.json()
        except(requests.exceptions.RequestException, requests.exceptions.Timeout) as e:
            print(f"[시도 {attempt}] 에러 발생: {e}")
            if attempt < max_retries -1: # 1,2,4, {}
                time.sleep(backoff_factor ** attempt)
    return {}





def read_postgres_table(table_name: str) -> list:
    """PostgreSQL 전용 수집 함수"""
    pass


def read_oracle_table(table_name: str) -> list:
    """Oracle 전용 수집 함수"""
    pass

