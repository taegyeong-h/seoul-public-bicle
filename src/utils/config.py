from pathlib import Path
import tomllib


PROJECT_ROOT = Path(__file__).resolve().parents[2]

def load_config() -> dict:
    """개발 환경 설정 파일(config/dev.toml)을 불러옵니다."""
    config_path = Path(__file__).resolve().parents[2] /"config" / "dev.toml"

    with open(config_path, "rb") as f:
        return tomllib.load(f)



