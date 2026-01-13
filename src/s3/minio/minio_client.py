import os
from io import BytesIO
from minio import Minio

class MinioClient:
    def __init__(
        self,
        endpoint: str = None,
        access_key: str = None,
        secret_key: str = None,
        secure: bool = None,
        buckets: list = None,  # now a list of bucket names
    ):
        self.endpoint = endpoint or os.getenv("MINIO_ENDPOINT", "minio:9000")
        self.access_key = access_key or os.getenv("MINIO_ACCESS_KEY", "minioadmin")
        self.secret_key = secret_key or os.getenv("MINIO_SECRET_KEY", "minioadmin")
        self.secure = (
            secure
            if secure is not None
            else os.getenv("MINIO_SECURE", "false").lower() == "true"
        )

        if not buckets or not isinstance(buckets, list):
            buckets = [os.getenv("MINIO_DEFAULT_BUCKET", "dem-reddit-stock-pipeline")]
        self.buckets = buckets

        self.client = Minio(
            self.endpoint,
            access_key=self.access_key,
            secret_key=self.secret_key,
            secure=self.secure,
        )

        # Ensure all buckets exist
        for bucket_name in self.buckets:
            self.ensure_bucket(bucket_name)

    def ensure_bucket(self, bucket_name: str):
        if not self.client.bucket_exists(bucket_name):
            self.client.make_bucket(bucket_name)
            print(f"Bucket created: {bucket_name}")
        else:
            print(f"Bucket already exists: {bucket_name}")

    def get_object(self, bucket_name: str, path: str) -> bytes:
        if bucket_name not in self.buckets:
            raise ValueError(f"Unknown bucket: {bucket_name}")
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
        if bucket_name not in self.buckets:
            raise ValueError(f"Unknown bucket: {bucket_name}")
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