from io import BytesIO
from minio import Minio

from src.config.settings import (
    MINIO_ACCESS_KEY,
    MINIO_ENDPOINT,
    MINIO_SECRET_KEY,
    MINIO_SECURE
)

class MinioClient:
    def __init__(
        self,
        endpoint: str = MINIO_ENDPOINT,
        access_key: str = MINIO_ACCESS_KEY,
        secret_key: str = MINIO_SECRET_KEY,
        secure: bool = MINIO_SECURE,
    ):
        self.endpoint = endpoint
        self.access_key = access_key
        self.secret_key = secret_key
        self.secure = secure

        self.client = Minio(
            self.endpoint,
            access_key=self.access_key,
            secret_key=self.secret_key,
            secure=self.secure,
        )

    def ensure_bucket(self, bucket_name: str):
        if not self.client.bucket_exists(bucket_name):
            self.client.make_bucket(bucket_name)
            print(f"Bucket created: {bucket_name}")
        else:
            print(f"Bucket already exists: {bucket_name}")

    def get_object(self, bucket_name: str, path: str) -> bytes:
        try:
            response = self.client.get_object(bucket_name, path)
            data = response.read()
            response.close()
            response.release_conn()
            print(f"Read file from {bucket_name}: {path}")
            return data
        except Exception as e:
            print(f"Could not read file '{path}' from {bucket_name}: {e}")
            return b""

    def put_object(self, bucket_name: str, path: str, data: bytes, content_type="application/octet-stream"):
        try:
            self.client.put_object(
                bucket_name,
                path,
                data=BytesIO(data),
                length=len(data),
                content_type=content_type,
            )
            print(f"Wrote file to {bucket_name}: {path}")
        except Exception as e:
            print(f"Could not write file '{path}' to {bucket_name}: {e}")