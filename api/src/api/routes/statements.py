# src/api/routes/statements.py
from fastapi import APIRouter, HTTPException, Query
from typing import Optional
from boto3.dynamodb.conditions import Key
from datetime import datetime, timezone
from io import StringIO
import csv
import os

from botocore.exceptions import ParamValidationError
from ...utils.ddb import (
    TBL_STATEMENTS, TBL_TRANSACTIONS,
    dec2float, enc_cursor, dec_cursor
)
from ...utils.sqs_client import enqueue_document  # we’ll re-use your enqueue to trigger reprocess

router = APIRouter(prefix="/statements", tags=["statements"])

@router.get("/{statement_id}")
def get_statement(statement_id: str):
    r = TBL_STATEMENTS.get_item(Key={"statement_id": statement_id})
    it = r.get("Item")
    if not it:
        raise HTTPException(404, "Statement not found")
    return dec2float(it)
@router.get("/{statement_id}/transactions")
def list_transactions(
    statement_id: str,
    limit: int = Query(50, ge=1, le=200),
    cursor: Optional[str] = None,
    type: Optional[str] = Query(None, pattern="^(DEBIT|CREDIT)$"),
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
):
    # Build kwargs WITHOUT ExclusiveStartKey unless present
    kwargs = {
        "KeyConditionExpression": Key("statement_id").eq(statement_id),
        "Limit": limit,
        "ScanIndexForward": True
    }

    # Be defensive: Postman sometimes sends "null" or empty string
    lek = dec_cursor(cursor) if cursor and cursor.lower() != "null" else None
    if lek:
        kwargs["ExclusiveStartKey"] = lek

    try:
        q = TBL_TRANSACTIONS.query(**kwargs)
    except ParamValidationError:
        # If something slipped through, retry once without ExclusiveStartKey
        kwargs.pop("ExclusiveStartKey", None)
        q = TBL_TRANSACTIONS.query(**kwargs)

    items = q.get("Items", [])

    if type:
        items = [i for i in items if i.get("type") == type]

    if date_from or date_to:
        def in_rng(it):
            d = it.get("transaction_date")
            return (not date_from or (d and d >= date_from)) and (not date_to or (d and d <= date_to))
        items = [i for i in items if in_rng(i)]

    return {
        "items": dec2float(items),
        "next_cursor": enc_cursor(q.get("LastEvaluatedKey"))
    }

@router.get("/export/{statement_id}.csv")
def export_statement_csv(statement_id: str):
    # verify statement exists
    s = TBL_STATEMENTS.get_item(Key={"statement_id": statement_id}).get("Item")
    if not s:
        raise HTTPException(404, "Statement not found")

    out = StringIO()
    w = csv.writer(out)
    w.writerow(["transaction_id","transaction_date","type","amount","description","raw_description","document_id","client_id"])

    lek = None
    while True:
        # Build kwargs WITHOUT ExclusiveStartKey unless present
        kwargs = {
            "KeyConditionExpression": Key("statement_id").eq(statement_id),
            "Limit": 200,
            "ScanIndexForward": True,
        }
        if lek:
            kwargs["ExclusiveStartKey"] = lek

        try:
            q = TBL_TRANSACTIONS.query(**kwargs)
        except ParamValidationError:
            # If a stray None sneaks in, retry once without it
            kwargs.pop("ExclusiveStartKey", None)
            q = TBL_TRANSACTIONS.query(**kwargs)

        items = q.get("Items", [])
        for it in items:
            it = dec2float(it)
            w.writerow([
                it.get("transaction_id"),
                it.get("transaction_date"),
                it.get("type"),
                it.get("amount"),
                it.get("description"),
                it.get("raw_description"),
                it.get("document_id"),
                it.get("client_id"),
            ])

        lek = q.get("LastEvaluatedKey")
        if not lek:
            break

    csv_bytes = out.getvalue().encode()
    return (
        csv_bytes,
        200,
        {
            "Content-Type": "text/csv",
            "Content-Disposition": f'attachment; filename="statement_{statement_id}.csv"'
        }
    )
# Simple reprocess endpoints (enqueue a message your Processor understands)
@router.post("/{statement_id}:reprocess")
def reprocess_statement(statement_id: str):
    s = TBL_STATEMENTS.get_item(Key={"statement_id": statement_id}).get("Item")
    if not s:
        raise HTTPException(404, "Statement not found")

    # Your processor expects document context; re-enqueue with flags
    msg_id = enqueue_document(
        queue_url=os.environ.get("PROCESSING_QUEUE_URL", ""),
        document_id=s["document_id"],
        client_id=s["client_id"],
        s3_bucket=os.environ.get("DOCUMENTS_BUCKET", ""),
        s3_key=s.get("s3_key") or s.get("document_s3_key",""),
        source="admin-reprocess",
        force_ocr=False,
        force_llm=True,
        schema_version=s.get("schema_version","1.1"),
    )
    return {"reprocess_enqueued": True, "queue_message_id": msg_id, "target": "LLM_ONLY"}
