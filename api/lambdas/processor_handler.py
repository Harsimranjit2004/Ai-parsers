
"""
processor_handler.py
- SQS-triggered Lambda
- For each uploaded document:
  1) Upsert document + statement rows in DynamoDB
  2) Run Textract OCR (sync for images, async for PDFs/TIFF)
  3) Store OCR text to S3
  4) Run GPT-4o-mini to parse OCR into structured JSON
  5) Store structured JSON to S3
  6) Update statuses in DynamoDB
  7) Batch-write transactions into TRANSACTIONS_TABLE
"""

import json
import os
import time
import mimetypes
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional
import re
from decimal import Decimal  # ✅ NEW
import boto3
from botocore.exceptions import ClientError
from openai import OpenAI

# ---------- AWS clients/resources ----------
DDB = boto3.resource("dynamodb")
S3 = boto3.client("s3")
TEXTRACT = boto3.client("textract")

# ---------- Config / Env ----------
DOCUMENTS_TABLE = os.environ.get("DOCUMENTS_TABLE")
STATEMENTS_TABLE = os.environ.get("STATEMENTS_TABLE")
TRANSACTIONS_TABLE = "broker-transactions"
ARTIFACTS_BUCKET = os.environ.get("ARTIFACTS_BUCKET") or os.environ.get("DOCUMENTS_BUCKET")
# OPENAI_API_KEY = os.environ.get("OPENAI_API_KEY")

openai_client = OpenAI(api_key="")

# Content-type routing
SYNC_TYPES  = {"image/jpeg", "image/png"}
ASYNC_TYPES = {"application/pdf", "image/tiff"}

# ---------- Globals ----------
docs_tbl = DDB.Table(DOCUMENTS_TABLE) if DOCUMENTS_TABLE else None
stmts_tbl = DDB.Table(STATEMENTS_TABLE) if STATEMENTS_TABLE else None
txns_tbl  = DDB.Table(TRANSACTIONS_TABLE) if TRANSACTIONS_TABLE else None

# ---------- Utils ----------
def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()

def _require_env():
    missing = [n for n, val in [
        ("DOCUMENTS_TABLE", DOCUMENTS_TABLE),
        ("STATEMENTS_TABLE", STATEMENTS_TABLE),
        ("TRANSACTIONS_TABLE", TRANSACTIONS_TABLE),
        ("ARTIFACTS_BUCKET", ARTIFACTS_BUCKET),
        # ("OPENAI_API_KEY", OPENAI_API_KEY),
    ] if not val]
    if missing:
        raise RuntimeError(f"Missing required env vars: {', '.join(missing)}")

def _guess_content_type(bucket: str, key: str) -> str:
    try:
        head = S3.head_object(Bucket=bucket, Key=key)
        ctype = (head.get("ContentType") or "").lower()
        if ctype and ctype != "application/octet-stream":
            return ctype
    except ClientError:
        pass
    ctype, _ = mimetypes.guess_type(key)
    ctype = (ctype or "").lower()
    if not ctype or ctype == "application/octet-stream":
        if key.lower().endswith(".pdf"): return "application/pdf"
        if key.lower().endswith((".jpg", ".jpeg")): return "image/jpeg"
        if key.lower().endswith(".png"): return "image/png"
        if key.lower().endswith((".tif", ".tiff")): return "image/tiff"
    return ctype

def _friendly_textract_error(e: ClientError) -> RuntimeError:
    code = e.response.get("Error", {}).get("Code")
    if code == "SubscriptionRequiredException":
        return RuntimeError("Textract not enabled for this account/region.")
    if code in ("ThrottlingException", "ProvisionedThroughputExceededException"):
        return RuntimeError("Textract throttled; try again shortly.")
    return RuntimeError(str(e))

# ---------- JSON helpers (Decimal-safe) ----------
def _floats_to_decimal(obj: Any) -> Any:
    """Recursively convert Python float -> Decimal for DynamoDB writes."""
    if isinstance(obj, float):
        # Convert via string to avoid binary float issues
        return Decimal(str(obj))
    if isinstance(obj, list):
        return [_floats_to_decimal(x) for x in obj]
    if isinstance(obj, dict):
        return {k: _floats_to_decimal(v) for k, v in obj.items()}
    return obj

def _decimals_to_float(obj: Any) -> Any:
    """Recursively convert Decimal -> float for pretty JSON artifacts in S3."""
    if isinstance(obj, Decimal):
        # Safe cast; if non-finite, stringify instead
        f = float(obj)
        if f != f or f in (float("inf"), float("-inf")):
            return str(obj)
        return f
    if isinstance(obj, list):
        return [_decimals_to_float(x) for x in obj]
    if isinstance(obj, dict):
        return {k: _decimals_to_float(v) for k, v in obj.items()}
    return obj

# ---------- DynamoDB ----------
def _put_document_initial(payload: Dict[str, Any]) -> None:
    docs_tbl.put_item(Item={
        "document_id": payload["document_id"],
        "client_id": payload["client_id"],
        "created_at": payload.get("created_at", now_iso()),
        "updated_at": now_iso(),
        "status": "RECEIVED",
        "s3_bucket": payload["s3_bucket"],
        "s3_key": payload["s3_key"],
        "source": payload.get("source", "manual"),
    })

def _put_statement_placeholder(payload: Dict[str, Any]) -> str:
    sid = payload.get("statement_id") or payload["document_id"]
    stmts_tbl.put_item(Item={
        "statement_id": sid,
        "document_id": payload["document_id"],
        "client_id": payload["client_id"],
        "created_at": now_iso(),
        "updated_at": now_iso(),
        "status": "PENDING_OCR",
    })
    return sid

def _update_doc(document_id: str, status: str, extra: Optional[Dict[str, Any]] = None) -> None:
    names, vals = {"#st": "status"}, {":s": status, ":u": now_iso()}
    expr = "SET #st=:s, updated_at=:u"
    if extra:
        for k, v in extra.items():
            names[f"#{k}"] = k
            vals[f":{k}"] = v
            expr += f", #{k}=:{k}"
    docs_tbl.update_item(Key={"document_id": document_id}, UpdateExpression=expr,
                         ExpressionAttributeNames=names, ExpressionAttributeValues=vals)

def _update_stmt(statement_id: str, status: str, extra: Optional[Dict[str, Any]] = None) -> None:
    names, vals = {"#st": "status"}, {":s": status, ":u": now_iso()}
    expr = "SET #st=:s, updated_at=:u"
    if extra:
        for k, v in extra.items():
            names[f"#{k}"] = k
            vals[f":{k}"] = v
            expr += f", #{k}=:{k}"
    stmts_tbl.update_item(Key={"statement_id": statement_id}, UpdateExpression=expr,
                          ExpressionAttributeNames=names, ExpressionAttributeValues=vals)

def _batch_write_transactions(transactions: List[Dict[str, Any]], statement_id: str, client_id: str) -> None:
    if not transactions: return
    # Ensure Decimal types for numbers
    transactions = _floats_to_decimal(transactions)  # ✅ enforce Decimal for any floats
    with txns_tbl.batch_writer() as batch:
        for i, txn in enumerate(transactions):
            txn_id = f"{statement_id}#{i:04d}"
            item = {
                "statement_id": statement_id,
                "transaction_id": txn_id,
                "client_id": client_id,
                "created_at": now_iso(),
                "updated_at": now_iso(),
                **txn
            }
            batch.put_item(Item=item)

# ---------- Textract ----------
def _textract_sync(bucket: str, key: str) -> str:
    try:
        resp = TEXTRACT.detect_document_text(Document={"S3Object": {"Bucket": bucket, "Name": key}})
    except ClientError as e:
        raise _friendly_textract_error(e)
    return "\n".join([b["Text"] for b in resp.get("Blocks", []) if b.get("BlockType") == "LINE"])

def _textract_async(bucket: str, key: str, poll_delay: float = 2.0, max_wait_s: int = 900) -> str:
    try:
        job = TEXTRACT.start_document_text_detection(DocumentLocation={"S3Object": {"Bucket": bucket, "Name": key}})
    except ClientError as e:
        raise _friendly_textract_error(e)
    job_id, blocks, next_token, waited = job["JobId"], [], None, 0.0
    while True:
        time.sleep(poll_delay); waited += poll_delay
        if waited > max_wait_s:
            raise TimeoutError(f"Textract job {job_id} timed out")
        params = {"JobId": job_id, "MaxResults": 1000}
        if next_token: params["NextToken"] = next_token
        resp = TEXTRACT.get_document_text_detection(**params)
        status = resp["JobStatus"]
        if status == "SUCCEEDED":
            blocks.extend(resp.get("Blocks", []))
            next_token = resp.get("NextToken")
            if not next_token: break
        elif status in ("FAILED", "PARTIAL_SUCCESS"):
            raise RuntimeError(f"Textract job {job_id} status={status}")
        else:
            next_token = resp.get("NextToken"); continue
    return "\n".join([b["Text"] for b in blocks if b.get("BlockType") == "LINE"])

# ---------- S3 ----------
def _write_artifact_text(bucket: str, key: str, text: str) -> None:
    S3.put_object(Bucket=bucket, Key=key, Body=text.encode("utf-8"), ContentType="text/plain")

def _write_artifact_json(bucket: str, key: str, data: Dict[str, Any]) -> None:
    # Convert Decimal -> float for readable JSON artifacts
    safe = _decimals_to_float(data)  # ✅ new
    S3.put_object(Bucket=bucket, Key=key,
                  Body=json.dumps(safe, indent=2, ensure_ascii=False).encode("utf-8"),
                  ContentType="application/json")

# ---------- GPT Extraction ----------
EXTRACTION_PROMPT = """You are a financial document parser.  
I will provide you with the raw text of a bank statement.  
Your task is to extract the data into **clean, structured JSON** with the following rules:

1. **Top-level fields**:
   - bank_name
   - account_plan
   - account_holder_name
   - account_number
   - branch_address
   - mailing_address
   - currency (infer CAD if Canadian bank)
   - statement_period { start_date, end_date }
   - summary { opening_balance, total_withdrawals, total_deposits, closing_balance }

2. **Transactions array**:
   Each transaction must be represented as an object with:
   - date (ISO format: YYYY-MM-DD, use year from statement period)
   - type (one of: deposit, withdrawal, pos, payroll, mb_transfer, misc_payment, error_correction, gst, provincial_payment, closing_balance, opening_balance)
   - amount (number, no $ sign)
   - direction (credit or debit)
   - description (clean human-readable)
   - balance_after (number, if shown in statement)
   - raw (optional: original raw text line)

3. Normalize common cases:
   - "Point of sale purchase" → type = pos, direction = debit
   - "Free Interac E-Transfer" with money in → deposit, direction = credit
   - "Free Interac E-Transfer" with money out → withdrawal, direction = debit
   - "Payroll dep." → payroll, direction = credit
   - "MB-Transfer to Credit Card" → mb_transfer, direction = debit
   - "Error correction" → error_correction
   - "GST" → gst
   - "Provincial Payment" → provincial_payment
   - "Closing Balance" → closing_balance
   - "Opening Balance" → opening_balance

4. Preserve **exact amounts** from the statement (as floats).
5. Include **all transactions in order** exactly as they appear.

Return only valid JSON. Do not add explanations.
"""

def extract_with_openai_gpt(ocr_text: str, client_id: str, document_id: str) -> Dict[str, Any]:
    try:
        resp = openai_client.chat.completions.create(
            model="gpt-4o-mini",
            messages=[
                {"role": "system", "content": EXTRACTION_PROMPT},
                {"role": "user", "content": ocr_text}
            ],
            temperature=0,
            max_tokens=8000,
            response_format={"type": "json_object"}
        )
        content = resp.choices[0].message.content.strip()

        # Save raw JSON-ish string before parsing
        raw_key = f"artifacts/structured/{client_id}/{document_id}_raw.txt"
        _write_artifact_text(ARTIFACTS_BUCKET, raw_key, content)

        # Force JSON parse, with Decimal for numbers (✅ key fix)
        try:
            return json.loads(content, parse_float=Decimal)  # ✅ Decimals from the start
        except json.JSONDecodeError as je:
            # Attempt a quick cleanup, then parse with Decimal
            fixed = re.sub(r",\s*([}\]])", r"\1", content)  # remove trailing commas
            fixed = re.sub(r"(\w+):", r'"\1":', fixed)      # naive key quote
            try:
                return json.loads(fixed, parse_float=Decimal)  # ✅ Decimals
            except Exception:
                return {
                    "success": False,
                    "error": f"Invalid JSON after cleanup: {str(je)}",
                    "raw_output_s3_key": raw_key
                }

    except Exception as e:
        print(f"OpenAI extraction failed: {e}")
        return {"success": False, "error": str(e)}

# ---------- Lambda handler ----------
def handler(event, context):
    _require_env()
    results: List[Dict[str, Any]] = []

    for record in event.get("Records", []):
        doc_id, stmt_id = None, None
        try:
            payload = json.loads(record.get("body") or "{}")
            for k in ("document_id", "client_id", "s3_bucket", "s3_key"):
                if k not in payload: raise ValueError(f"Missing field '{k}'")

            bucket, key = payload["s3_bucket"], payload["s3_key"]
            S3.head_object(Bucket=bucket, Key=key)  # Ensure file exists

            _put_document_initial(payload)
            stmt_id = _put_statement_placeholder(payload)
            doc_id = payload["document_id"]

            _update_doc(doc_id, "OCR_IN_PROGRESS")
            _update_stmt(stmt_id, "OCR_IN_PROGRESS")

            ctype = _guess_content_type(bucket, key)
            ocr_text = _textract_sync(bucket, key) if ctype in SYNC_TYPES else \
                       _textract_async(bucket, key) if ctype in ASYNC_TYPES else \
                       (_ for _ in ()).throw(ValueError(f"Unsupported type {ctype}"))

            ocr_key = f"artifacts/ocr/{payload['client_id']}/{doc_id}.txt"
            _write_artifact_text(ARTIFACTS_BUCKET, ocr_key, ocr_text)

            # GPT extraction (numbers as Decimal)
            gpt_result = extract_with_openai_gpt(ocr_text, payload["client_id"], doc_id)

            # Save structured JSON to S3 (convert Decimal -> float for readability)
            json_key = f"artifacts/structured/{payload['client_id']}/{doc_id}.json"
            _write_artifact_json(ARTIFACTS_BUCKET, json_key, gpt_result)

            # Batch transactions if present (Decimal-safe)
            _batch_write_transactions(gpt_result.get("transactions", []), stmt_id, payload["client_id"])

            _update_doc(doc_id, "EXTRACTED", {"ocr_text_s3_key": ocr_key, "structured_key": json_key})
            _update_stmt(stmt_id, "EXTRACTED", {"ocr_text_s3_key": ocr_key, "structured_key": json_key})

            results.append({"ok": True, "document_id": doc_id, "statement_id": stmt_id,
                            "ocr_text_key": ocr_key, "json_key": json_key})

        except Exception as e:
            if doc_id: _update_doc(doc_id, "FAILED", {"error": str(e)[:1000]})
            if stmt_id: _update_stmt(stmt_id, "FAILED", {"error": str(e)[:1000]})
            results.append({"ok": False, "error": str(e), "record": record.get("messageId")})

    print(json.dumps({"time": now_iso(), "processed": results}, default=str))
    return {"statusCode": 200, "results": results}
