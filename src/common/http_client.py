import time
import requests

class HttpClient:
    """외부 API 순간 장애 대응 지수 백오프 재시도 클라이언트"""
    def __init__(self, max_retries: int = 3, backoff_factor: int = 2):
        self.max_retries = max_retries
        self.backoff_factor = backoff_factor

    def get_json(self, url: str) -> dict:
        for attempt in range(self.max_retries):
            try:
                response = requests.get(url, timeout=10)
                response.raise_for_status()
                return response.json()
            except (requests.exceptions.RequestException, requests.exceptions.Timeout) as e:
                print(f"[시도 {attempt + 1}] API 요청 에러: {e}")
                if attempt < self.max_retries - 1:
                    time.sleep(self.backoff_factor ** attempt)
        return {}