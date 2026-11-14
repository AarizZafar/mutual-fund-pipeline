import os
from azure.storage.filedatalake import DataLakeServiceClient

from config import CONTAINER_NAME


def get_datalake_service_client() -> DataLakeServiceClient:
    conn_str       = os.environ["MF_DATA_STORAGE_CONNECTION_STRING"]
    return DataLakeServiceClient.from_connection_string(conn_str)


def get_container_client():
    service_client = get_datalake_service_client()
    return service_client.get_file_system_client(file_system=CONTAINER_NAME)


def upload_csv(file_system_client, path: str, df):
    file_client    = file_system_client.get_file_client(path)
    data           = df.to_csv(index=False).encode("utf-8")
    file_client.upload_data(data, overwrite=True)