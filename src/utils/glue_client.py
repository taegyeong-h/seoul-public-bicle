import boto3


def get_glue_client(aws_cfg: dict):
    return boto3.client(
        "glue",
        aws_access_key_id=aws_cfg["access_key_id"],
        aws_secret_access_key=aws_cfg["secret_access_key"],
        region_name=aws_cfg["region"],
    )


def ensure_glue_database(aws_cfg: dict, glue_db_name: str) -> None:
    """1단계: Glue DB 존재 확인 및 생성 (멱등성 보장)"""
    client = get_glue_client(aws_cfg)
    try:
        client.create_database(DatabaseInput={"Name": glue_db_name})
        print(f"[Glue DB] 신규 생성 완료: {glue_db_name}")
    except client.exceptions.AlreadyExistsException:
        print(f"[Glue DB] 이미 존재함 (통과): {glue_db_name}")


def ensure_and_run_crawler(
        aws_cfg: dict,
        glue_db_name: str,
        crawler_name: str,
        s3_target_path: str
) -> None:
    """2단계: 크롤러 존재 확인/생성 및 안전 실행 (Safe Check)"""
    client = get_glue_client(aws_cfg)

    # 1. 크롤러가 없으면 신규 생성, 있으면 통과
    try:
        client.create_crawler(
            Name=crawler_name,
            Role=aws_cfg["glue_role_arn"],
            DatabaseName=glue_db_name,
            Targets={"S3Targets": [{"Path": s3_target_path}]},
        )
        print(f"[Crawler] 신규 생성 완료: {crawler_name}")
    except client.exceptions.AlreadyExistsException:
        print(f"[Crawler] 이미 존재함 (통과): {crawler_name}")

    # 2. 크롤러 상태 사전 체크 후 READY 일 때만 실행
    try:
        response = client.get_crawler(Name=crawler_name)
        state = response["Crawler"]["State"]

        if state == "READY":
            client.start_crawler(Name=crawler_name)
            print(f"[Crawler] 크롤링 시작! ({crawler_name}) -> S3 새 파티션 스캔 중...")
        else:
            print(f"[Crawler] 현재 실행 중이거나 중지 중입니다. (현재 상태: {state}) -> 통과")
    except Exception as e:
        print(f"[Crawler] 상태 확인/실행 중 에러 발생: {e}")