import boto3
from botocore.exceptions import ClientError
from .logger import logger
from ..config.settings import settings

s3_client = boto3.client("s3", region_name=settings.AWS_REGION)

def generate_presigned_url(bucket: str, key: str, content_type: str, expires_in: int = 900) -> str:
    try:
        return s3_client.generate_presigned_url(
            "put_object",
            Params={"Bucket": bucket, "Key": key, "ContentType": content_type},
            ExpiresIn=expires_in,
        )
    except ClientError as e:
        logger.error(f"Failed to generate presigned URL: {e}")
        raise
