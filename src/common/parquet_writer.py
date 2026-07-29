import os
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.fs as pafs

MEMORY_FLUSH_LIMIT = int(os.getenv("DATA_FLUSH_LIMIT", 50000))


def write_stream_to_parquet(fs, target_file_path: str, row_generator, flush_limit=MEMORY_FLUSH_LIMIT):
    """
    제너레이터(Stream)에서 받아온 데이터를 5만 건 단위로 메모리(Flush)하며 Parquet으로 밀어 넣는 함수
    """
    if isinstance(fs, pafs.LocalFileSystem):
        os.makedirs(os.path.dirname(target_file_path), exist_ok=True)

    buffer_rows = []
    writer, stream = None, None

    try:
        for rows_chunk in row_generator:
            buffer_rows.extend(rows_chunk)

            # 5만 건 임계치 도달 시 메모리 방어선(Flush) 가동
            if len(buffer_rows) >= flush_limit:
                batch_table = pa.Table.from_pylist(buffer_rows)
                if writer is None:
                    stream = fs.open_output_stream(target_file_path)
                    writer = pq.ParquetWriter(stream, batch_table.schema)

                writer.write_table(batch_table)
                print(f" 🌊 [Buffer Flush] {len(buffer_rows)}행 스토리지 적재 완료.")
                buffer_rows.clear()

        # 잔여 데이터 처리
        if buffer_rows:
            batch_table = pa.Table.from_pylist(buffer_rows)
            if writer is None:
                stream = fs.open_output_stream(target_file_path)
                writer = pq.ParquetWriter(stream, batch_table.schema)
            writer.write_table(batch_table)
            buffer_rows.clear()

    finally:
        if writer:
            writer.close()
        if stream:
            stream.close()