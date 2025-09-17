from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field, constr
from uuid import uuid4
from datetime import datetime, timezone
from typing import Optional, Literal

from ...config.settings import settings
from ...utils.s3_client import generate_presigned_url
from ...utils.sqs_client import enqueue_document
from ...utils.logger import logger

router = APIRouter(prefix="/documents", tags=["documents"])

# Request schema
class UploadInitRequest(BaseModel):
    client_id: constr(strip_whitespace=True, min_length=3)
    filename: str = Field(..., example="statement_july.pdf")
    content_type: str = Field(default="application/pdf")
    source: Literal["manual", "email", "batch"] = "manual"

# Response schema
class UploadInitResponse(BaseModel):
    document_id: str
    s3_bucket: str
    s3_key: str
    presigned_url: str
    expires_in_seconds: int = 900
    queue_message_id: Optional[str] = None

@router.post("/upload", response_model=UploadInitResponse, status_code=201)
def init_upload(req: UploadInitRequest):
    if not settings.DOCUMENTS_BUCKET:
        raise HTTPException(status_code=500, detail="DOCUMENTS_BUCKET not configured")

    # Generate IDs & keys
    document_id = str(uuid4())
    s3_key = f"documents/{req.client_id}/{document_id}/{req.filename}"

    # Generate presigned URL
    url = generate_presigned_url(
        bucket=settings.DOCUMENTS_BUCKET,
        key=s3_key,
        content_type=req.content_type,
        expires_in=900,
    )

    # Enqueue placeholder job
    message_id = None
    if settings.PROCESSING_QUEUE_URL:
        message_id = enqueue_document(
            queue_url=settings.PROCESSING_QUEUE_URL,
            document_id=document_id,
            client_id=req.client_id,
            s3_bucket=settings.DOCUMENTS_BUCKET,
            s3_key=s3_key,
            source=req.source,
        )

    logger.info(f"Initialized upload for document {document_id} client={req.client_id}")

    return UploadInitResponse(
        document_id=document_id,
        s3_bucket=settings.DOCUMENTS_BUCKET,
        s3_key=s3_key,
        presigned_url=url,
        queue_message_id=message_id,
    )
