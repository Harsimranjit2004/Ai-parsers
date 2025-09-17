import boto3
from botocore.exceptions import ClientError
from .logger import logger
from ..config.settings import settings
import json
from datetime import datetime, timezone

sqs_client = boto3.client("sqs", region_name=settings.AWS_REGION)

def enqueue_document(queue_url: str, document_id: str, client_id: str, s3_bucket: str, s3_key: str, source: str):
    payload = {
        "document_id": document_id,
        "client_id": client_id,
        "s3_bucket": s3_bucket,
        "s3_key": s3_key,
        "source": source,
        "created_at": datetime.now(timezone.utc).isoformat(),
    }
    try:
        resp = sqs_client.send_message(
            QueueUrl=queue_url,
            MessageBody=json.dumps(payload),
        )
        return resp.get("MessageId")
    except ClientError as e:
        logger.error(f"Failed to enqueue document {document_id}: {e}")
        return None
