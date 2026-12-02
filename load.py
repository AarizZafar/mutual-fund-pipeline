import os
import io
import numpy as np
from azure.storage.filedatalake import DataLakeServiceClient

from config import CONTAINER_NAME


def get_datalake_service_client() -> DataLakeServiceClient:
    conn_str       = os.environ["MF_DATA_STORAGE_CONNECTION_STRING"]
    return DataLakeServiceClient.from_connection_string(conn_str)


def get_container_client():
    service_client = get_datalake_service_client()
    return service_client.get_file_system_client(file_system=CONTAINER_NAME)


def upload_parquet_partitioned(file_system_client, path_prefix: str, df, num_partitions: int = 4):
    split_indices = np.array_split(np.arange(len(df)), num_partitions)
    chunks = [df.iloc[idx] for idx in split_indices]

    for i, chunk in enumerate(chunks):
        if chunk.empty:
            continue
        file_client = file_system_client.get_file_client(f"{path_prefix}/part-{i:05d}.parquet")
        buffer = io.BytesIO()
        chunk.to_parquet(buffer, index=False, engine="pyarrow")
        buffer.seek(0)
        file_client.upload_data(buffer.read(), overwrite=True)