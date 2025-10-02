
# """
# processor_handler.py
# - SQS-triggered Lambda
# - For each uploaded document:
#   1) Upsert document + statement rows in DynamoDB
#   2) Run Textract OCR (sync for images, async for PDFs/TIFF)
#   3) Store OCR text to S3
#   4) Run GPT-4o-mini to parse OCR into structured JSON
#   5) Store structured JSON to S3
#   6) Update statuses in DynamoDB
#   7) Batch-write transactions into TRANSACTIONS_TABLE
# """

# import json
# import os
# import time
# import mimetypes
# from datetime import datetime, timezone
# from typing import Dict, Any, List, Optional
# import re
# from decimal import Decimal  # ✅ NEW
# import boto3
# from botocore.exceptions import ClientError
# from openai import OpenAI

# # ---------- AWS clients/resources ----------
# DDB = boto3.resource("dynamodb")
# S3 = boto3.client("s3")
# TEXTRACT = boto3.client("textract")

# # ---------- Config / Env ----------
# DOCUMENTS_TABLE = os.environ.get("DOCUMENTS_TABLE")
# STATEMENTS_TABLE = os.environ.get("STATEMENTS_TABLE")
# TRANSACTIONS_TABLE = "broker-transactions"
# ARTIFACTS_BUCKET = os.environ.get("ARTIFACTS_BUCKET") or os.environ.get("DOCUMENTS_BUCKET")
# # OPENAI_API_KEY = os.environ.get("OPENAI_API_KEY")

# openai_client = OpenAI(api_key=")

# # Content-type routing
# SYNC_TYPES  = {"image/jpeg", "image/png"}
# ASYNC_TYPES = {"application/pdf", "image/tiff"}

# # ---------- Globals ----------
# docs_tbl = DDB.Table(DOCUMENTS_TABLE) if DOCUMENTS_TABLE else None
# stmts_tbl = DDB.Table(STATEMENTS_TABLE) if STATEMENTS_TABLE else None
# txns_tbl  = DDB.Table(TRANSACTIONS_TABLE) if TRANSACTIONS_TABLE else None

# # ---------- Utils ----------
# def now_iso() -> str:
#     return datetime.now(timezone.utc).isoformat()

# def _require_env():
#     missing = [n for n, val in [
#         ("DOCUMENTS_TABLE", DOCUMENTS_TABLE),
#         ("STATEMENTS_TABLE", STATEMENTS_TABLE),
#         ("TRANSACTIONS_TABLE", TRANSACTIONS_TABLE),
#         ("ARTIFACTS_BUCKET", ARTIFACTS_BUCKET),
#         # ("OPENAI_API_KEY", OPENAI_API_KEY),
#     ] if not val]
#     if missing:
#         raise RuntimeError(f"Missing required env vars: {', '.join(missing)}")

# def _guess_content_type(bucket: str, key: str) -> str:
#     try:
#         head = S3.head_object(Bucket=bucket, Key=key)
#         ctype = (head.get("ContentType") or "").lower()
#         if ctype and ctype != "application/octet-stream":
#             return ctype
#     except ClientError:
#         pass
#     ctype, _ = mimetypes.guess_type(key)
#     ctype = (ctype or "").lower()
#     if not ctype or ctype == "application/octet-stream":
#         if key.lower().endswith(".pdf"): return "application/pdf"
#         if key.lower().endswith((".jpg", ".jpeg")): return "image/jpeg"
#         if key.lower().endswith(".png"): return "image/png"
#         if key.lower().endswith((".tif", ".tiff")): return "image/tiff"
#     return ctype

# def _friendly_textract_error(e: ClientError) -> RuntimeError:
#     code = e.response.get("Error", {}).get("Code")
#     if code == "SubscriptionRequiredException":
#         return RuntimeError("Textract not enabled for this account/region.")
#     if code in ("ThrottlingException", "ProvisionedThroughputExceededException"):
#         return RuntimeError("Textract throttled; try again shortly.")
#     return RuntimeError(str(e))

# # ---------- JSON helpers (Decimal-safe) ----------
# def _floats_to_decimal(obj: Any) -> Any:
#     """Recursively convert Python float -> Decimal for DynamoDB writes."""
#     if isinstance(obj, float):
#         # Convert via string to avoid binary float issues
#         return Decimal(str(obj))
#     if isinstance(obj, list):
#         return [_floats_to_decimal(x) for x in obj]
#     if isinstance(obj, dict):
#         return {k: _floats_to_decimal(v) for k, v in obj.items()}
#     return obj

# def _decimals_to_float(obj: Any) -> Any:
#     """Recursively convert Decimal -> float for pretty JSON artifacts in S3."""
#     if isinstance(obj, Decimal):
#         # Safe cast; if non-finite, stringify instead
#         f = float(obj)
#         if f != f or f in (float("inf"), float("-inf")):
#             return str(obj)
#         return f
#     if isinstance(obj, list):
#         return [_decimals_to_float(x) for x in obj]
#     if isinstance(obj, dict):
#         return {k: _decimals_to_float(v) for k, v in obj.items()}
#     return obj

# # ---------- DynamoDB ----------
# def _put_document_initial(payload: Dict[str, Any]) -> None:
#     docs_tbl.put_item(Item={
#         "document_id": payload["document_id"],
#         "client_id": payload["client_id"],
#         "created_at": payload.get("created_at", now_iso()),
#         "updated_at": now_iso(),
#         "status": "RECEIVED",
#         "s3_bucket": payload["s3_bucket"],
#         "s3_key": payload["s3_key"],
#         "source": payload.get("source", "manual"),
#     })

# def _put_statement_placeholder(payload: Dict[str, Any]) -> str:
#     sid = payload.get("statement_id") or payload["document_id"]
#     stmts_tbl.put_item(Item={
#         "statement_id": sid,
#         "document_id": payload["document_id"],
#         "client_id": payload["client_id"],
#         "created_at": now_iso(),
#         "updated_at": now_iso(),
#         "status": "PENDING_OCR",
#     })
#     return sid

# def _update_doc(document_id: str, status: str, extra: Optional[Dict[str, Any]] = None) -> None:
#     names, vals = {"#st": "status"}, {":s": status, ":u": now_iso()}
#     expr = "SET #st=:s, updated_at=:u"
#     if extra:
#         for k, v in extra.items():
#             names[f"#{k}"] = k
#             vals[f":{k}"] = v
#             expr += f", #{k}=:{k}"
#     docs_tbl.update_item(Key={"document_id": document_id}, UpdateExpression=expr,
#                          ExpressionAttributeNames=names, ExpressionAttributeValues=vals)

# def _update_stmt(statement_id: str, status: str, extra: Optional[Dict[str, Any]] = None) -> None:
#     names, vals = {"#st": "status"}, {":s": status, ":u": now_iso()}
#     expr = "SET #st=:s, updated_at=:u"
#     if extra:
#         for k, v in extra.items():
#             names[f"#{k}"] = k
#             vals[f":{k}"] = v
#             expr += f", #{k}=:{k}"
#     stmts_tbl.update_item(Key={"statement_id": statement_id}, UpdateExpression=expr,
#                           ExpressionAttributeNames=names, ExpressionAttributeValues=vals)

# def _batch_write_transactions(transactions: List[Dict[str, Any]], statement_id: str, client_id: str) -> None:
#     if not transactions: return
#     # Ensure Decimal types for numbers
#     transactions = _floats_to_decimal(transactions)  # ✅ enforce Decimal for any floats
#     with txns_tbl.batch_writer() as batch:
#         for i, txn in enumerate(transactions):
#             txn_id = f"{statement_id}#{i:04d}"
#             item = {
#                 "statement_id": statement_id,
#                 "transaction_id": txn_id,
#                 "client_id": client_id,
#                 "created_at": now_iso(),
#                 "updated_at": now_iso(),
#                 **txn
#             }
#             batch.put_item(Item=item)

# # ---------- Textract ----------
# def _textract_sync(bucket: str, key: str) -> str:
#     try:
#         resp = TEXTRACT.detect_document_text(Document={"S3Object": {"Bucket": bucket, "Name": key}})
#     except ClientError as e:
#         raise _friendly_textract_error(e)
#     return "\n".join([b["Text"] for b in resp.get("Blocks", []) if b.get("BlockType") == "LINE"])

# def _textract_async(bucket: str, key: str, poll_delay: float = 2.0, max_wait_s: int = 900) -> str:
#     try:
#         job = TEXTRACT.start_document_text_detection(DocumentLocation={"S3Object": {"Bucket": bucket, "Name": key}})
#     except ClientError as e:
#         raise _friendly_textract_error(e)
#     job_id, blocks, next_token, waited = job["JobId"], [], None, 0.0
#     while True:
#         time.sleep(poll_delay); waited += poll_delay
#         if waited > max_wait_s:
#             raise TimeoutError(f"Textract job {job_id} timed out")
#         params = {"JobId": job_id, "MaxResults": 1000}
#         if next_token: params["NextToken"] = next_token
#         resp = TEXTRACT.get_document_text_detection(**params)
#         status = resp["JobStatus"]
#         if status == "SUCCEEDED":
#             blocks.extend(resp.get("Blocks", []))
#             next_token = resp.get("NextToken")
#             if not next_token: break
#         elif status in ("FAILED", "PARTIAL_SUCCESS"):
#             raise RuntimeError(f"Textract job {job_id} status={status}")
#         else:
#             next_token = resp.get("NextToken"); continue
#     return "\n".join([b["Text"] for b in blocks if b.get("BlockType") == "LINE"])

# # ---------- S3 ----------
# def _write_artifact_text(bucket: str, key: str, text: str) -> None:
#     S3.put_object(Bucket=bucket, Key=key, Body=text.encode("utf-8"), ContentType="text/plain")

# def _write_artifact_json(bucket: str, key: str, data: Dict[str, Any]) -> None:
#     # Convert Decimal -> float for readable JSON artifacts
#     safe = _decimals_to_float(data)  # ✅ new
#     S3.put_object(Bucket=bucket, Key=key,
#                   Body=json.dumps(safe, indent=2, ensure_ascii=False).encode("utf-8"),
#                   ContentType="application/json")

# # ---------- GPT Extraction ----------
# EXTRACTION_PROMPT = """You are a financial document parser.  
# I will provide you with the raw text of a bank statement.  
# Your task is to extract the data into **clean, structured JSON** with the following rules:

# 1. **Top-level fields**:
#    - bank_name
#    - account_plan
#    - account_holder_name
#    - account_number
#    - branch_address
#    - mailing_address
#    - currency (infer CAD if Canadian bank)
#    - statement_period { start_date, end_date }
#    - summary { opening_balance, total_withdrawals, total_deposits, closing_balance }

# 2. **Transactions array**:
#    Each transaction must be represented as an object with:
#    - date (ISO format: YYYY-MM-DD, use year from statement period)
#    - type (one of: deposit, withdrawal, pos, payroll, mb_transfer, misc_payment, error_correction, gst, provincial_payment, closing_balance, opening_balance)
#    - amount (number, no $ sign)
#    - direction (credit or debit)
#    - description (clean human-readable)
#    - balance_after (number, if shown in statement)
#    - raw (optional: original raw text line)

# 3. Normalize common cases:
#    - "Point of sale purchase" → type = pos, direction = debit
#    - "Free Interac E-Transfer" with money in → deposit, direction = credit
#    - "Free Interac E-Transfer" with money out → withdrawal, direction = debit
#    - "Payroll dep." → payroll, direction = credit
#    - "MB-Transfer to Credit Card" → mb_transfer, direction = debit
#    - "Error correction" → error_correction
#    - "GST" → gst
#    - "Provincial Payment" → provincial_payment
#    - "Closing Balance" → closing_balance
#    - "Opening Balance" → opening_balance

# 4. Preserve **exact amounts** from the statement (as floats).
# 5. Include **all transactions in order** exactly as they appear.

# Return only valid JSON. Do not add explanations.
# """

# def extract_with_openai_gpt(ocr_text: str, client_id: str, document_id: str) -> Dict[str, Any]:
#     try:
#         resp = openai_client.chat.completions.create(
#             model="gpt-4o-mini",
#             messages=[
#                 {"role": "system", "content": EXTRACTION_PROMPT},
#                 {"role": "user", "content": ocr_text}
#             ],
#             temperature=0,
#             max_tokens=8000,
#             response_format={"type": "json_object"}
#         )
#         content = resp.choices[0].message.content.strip()

#         # Save raw JSON-ish string before parsing
#         raw_key = f"artifacts/structured/{client_id}/{document_id}_raw.txt"
#         _write_artifact_text(ARTIFACTS_BUCKET, raw_key, content)

#         # Force JSON parse, with Decimal for numbers (✅ key fix)
#         try:
#             return json.loads(content, parse_float=Decimal)  # ✅ Decimals from the start
#         except json.JSONDecodeError as je:
#             # Attempt a quick cleanup, then parse with Decimal
#             fixed = re.sub(r",\s*([}\]])", r"\1", content)  # remove trailing commas
#             fixed = re.sub(r"(\w+):", r'"\1":', fixed)      # naive key quote
#             try:
#                 return json.loads(fixed, parse_float=Decimal)  # ✅ Decimals
#             except Exception:
#                 return {
#                     "success": False,
#                     "error": f"Invalid JSON after cleanup: {str(je)}",
#                     "raw_output_s3_key": raw_key
#                 }

#     except Exception as e:
#         print(f"OpenAI extraction failed: {e}")
#         return {"success": False, "error": str(e)}

# # ---------- Lambda handler ----------
# def handler(event, context):
#     _require_env()
#     results: List[Dict[str, Any]] = []

#     for record in event.get("Records", []):
#         doc_id, stmt_id = None, None
#         try:
#             payload = json.loads(record.get("body") or "{}")
#             for k in ("document_id", "client_id", "s3_bucket", "s3_key"):
#                 if k not in payload: raise ValueError(f"Missing field '{k}'")

#             bucket, key = payload["s3_bucket"], payload["s3_key"]
#             S3.head_object(Bucket=bucket, Key=key)  # Ensure file exists

#             _put_document_initial(payload)
#             stmt_id = _put_statement_placeholder(payload)
#             doc_id = payload["document_id"]

#             _update_doc(doc_id, "OCR_IN_PROGRESS")
#             _update_stmt(stmt_id, "OCR_IN_PROGRESS")

#             ctype = _guess_content_type(bucket, key)
#             ocr_text = _textract_sync(bucket, key) if ctype in SYNC_TYPES else \
#                        _textract_async(bucket, key) if ctype in ASYNC_TYPES else \
#                        (_ for _ in ()).throw(ValueError(f"Unsupported type {ctype}"))

#             ocr_key = f"artifacts/ocr/{payload['client_id']}/{doc_id}.txt"
#             _write_artifact_text(ARTIFACTS_BUCKET, ocr_key, ocr_text)

#             # GPT extraction (numbers as Decimal)
#             gpt_result = extract_with_openai_gpt(ocr_text, payload["client_id"], doc_id)

#             # Save structured JSON to S3 (convert Decimal -> float for readability)
#             json_key = f"artifacts/structured/{payload['client_id']}/{doc_id}.json"
#             _write_artifact_json(ARTIFACTS_BUCKET, json_key, gpt_result)

#             # Batch transactions if present (Decimal-safe)
#             _batch_write_transactions(gpt_result.get("transactions", []), stmt_id, payload["client_id"])

#             _update_doc(doc_id, "EXTRACTED", {"ocr_text_s3_key": ocr_key, "structured_key": json_key})
#             _update_stmt(stmt_id, "EXTRACTED", {"ocr_text_s3_key": ocr_key, "structured_key": json_key})

#             results.append({"ok": True, "document_id": doc_id, "statement_id": stmt_id,
#                             "ocr_text_key": ocr_key, "json_key": json_key})

#         except Exception as e:
#             if doc_id: _update_doc(doc_id, "FAILED", {"error": str(e)[:1000]})
#             if stmt_id: _update_stmt(stmt_id, "FAILED", {"error": str(e)[:1000]})
#             results.append({"ok": False, "error": str(e), "record": record.get("messageId")})

#     print(json.dumps({"time": now_iso(), "processed": results}, default=str))
#     return {"statusCode": 200, "results": results}
"""
processor_handler.py - Complete Page-by-Page Implementation
- SQS-triggered Lambda
- OCR page by page using Textract
- Process each page separately with GPT-4o-mini
- Merge results intelligently
"""

import json
import os
import time
import mimetypes
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional
import re
from decimal import Decimal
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
        return Decimal(str(obj))
    if isinstance(obj, list):
        return [_floats_to_decimal(x) for x in obj]
    if isinstance(obj, dict):
        return {k: _floats_to_decimal(v) for k, v in obj.items()}
    return obj

def _decimals_to_float(obj: Any) -> Any:
    """Recursively convert Decimal -> float for pretty JSON artifacts in S3."""
    if isinstance(obj, Decimal):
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
    if not transactions:
        return
    transactions = _floats_to_decimal(transactions)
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

# ---------- Textract Page-by-Page ----------
def _textract_sync_per_page(bucket: str, key: str) -> List[str]:
    """
    Sync Textract - returns pages as list of strings.
    """
    try:
        resp = TEXTRACT.detect_document_text(
            Document={"S3Object": {"Bucket": bucket, "Name": key}}
        )
    except ClientError as e:
        raise _friendly_textract_error(e)
    
    # Group by page
    pages_dict = {}
    for block in resp.get("Blocks", []):
        if block.get("BlockType") == "LINE":
            page_num = block.get("Page", 1)
            if page_num not in pages_dict:
                pages_dict[page_num] = []
            pages_dict[page_num].append(block["Text"])
    
    sorted_pages = sorted(pages_dict.items())
    return ["\n".join(lines) for page_num, lines in sorted_pages]

def _textract_async_per_page(bucket: str, key: str, poll_delay: float = 2.0, max_wait_s: int = 900) -> List[str]:
    """
    Async Textract - returns pages as list of strings.
    """
    try:
        job = TEXTRACT.start_document_text_detection(
            DocumentLocation={"S3Object": {"Bucket": bucket, "Name": key}}
        )
    except ClientError as e:
        raise _friendly_textract_error(e)
    
    job_id, pages_dict, next_token, waited = job["JobId"], {}, None, 0.0
    
    while True:
        time.sleep(poll_delay)
        waited += poll_delay
        if waited > max_wait_s:
            raise TimeoutError(f"Textract job {job_id} timed out")
        
        params = {"JobId": job_id, "MaxResults": 1000}
        if next_token:
            params["NextToken"] = next_token
        
        resp = TEXTRACT.get_document_text_detection(**params)
        status = resp["JobStatus"]
        
        if status == "SUCCEEDED":
            # Group blocks by page
            for block in resp.get("Blocks", []):
                if block.get("BlockType") == "LINE":
                    page_num = block.get("Page", 1)
                    if page_num not in pages_dict:
                        pages_dict[page_num] = []
                    pages_dict[page_num].append(block["Text"])
            
            next_token = resp.get("NextToken")
            if not next_token:
                break
        elif status in ("FAILED", "PARTIAL_SUCCESS"):
            raise RuntimeError(f"Textract job {job_id} status={status}")
    
    # Return pages in order
    sorted_pages = sorted(pages_dict.items())
    return ["\n".join(lines) for page_num, lines in sorted_pages]

# ---------- S3 ----------
def _write_artifact_text(bucket: str, key: str, text: str) -> None:
    S3.put_object(Bucket=bucket, Key=key, Body=text.encode("utf-8"), ContentType="text/plain")

def _write_artifact_json(bucket: str, key: str, data: Dict[str, Any]) -> None:
    safe = _decimals_to_float(data)
    S3.put_object(Bucket=bucket, Key=key,
                  Body=json.dumps(safe, indent=2, ensure_ascii=False).encode("utf-8"),
                  ContentType="application/json")

# ---------- GPT Extraction ----------
EXTRACTION_PROMPT = """You are a financial document parser.  
I will provide you with the raw text of a bank statement page.  
Your task is to extract the data into **clean, structured JSON** with the following rules:

1. **Top-level fields** (extract if present on this page):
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
   - date (ISO format: YYYY-MM-DD)
   - type (one of: deposit, withdrawal, pos, payroll, mb_transfer, misc_payment, error_correction, gst, provincial_payment, closing_balance, opening_balance)
   - amount (number, no $ sign)
   - direction (credit or debit)
   - description (clean human-readable)
   - balance_after (number, if shown)
   - raw (optional: original raw text line)

3. Normalize transaction types:
   - "Point of sale purchase" → pos, debit
   - "Free Interac E-Transfer" (money in) → deposit, credit
   - "Free Interac E-Transfer" (money out) → withdrawal, debit
   - "Payroll dep." → payroll, credit
   - "MB-Transfer to Credit Card" → mb_transfer, debit

4. Extract ALL transactions on this page in order.
5. Preserve exact amounts as numbers (floats).

Return only valid JSON. No explanations.
"""

def extract_page_with_openai(page_text: str, page_num: int, total_pages: int) -> Dict[str, Any]:
    """
    Extract data from a single page.
    """
    page_context = f"""
You are processing page {page_num} of {total_pages} from a bank statement.

IMPORTANT:
- Extract ALL transactions visible on this page
- If you see account details or summary info, extract it
- Preserve exact amounts and dates
- If transactions seem incomplete, extract what you can see
"""
    
    try:
        resp = openai_client.chat.completions.create(
            model="gpt-4o-mini",
            messages=[
                {"role": "system", "content": EXTRACTION_PROMPT},
                {"role": "user", "content": f"{page_context}\n\nPage text:\n{page_text}"}
            ],
            temperature=0,
            max_tokens=8000,
            response_format={"type": "json_object"}
        )
        
        content = resp.choices[0].message.content.strip()
        
        # Parse with Decimal
        try:
            return json.loads(content, parse_float=Decimal)
        except json.JSONDecodeError as je:
            # Try cleanup
            fixed = re.sub(r",\s*([}\]])", r"\1", content)
            fixed = re.sub(r"(\w+):", r'"\1":', fixed)
            return json.loads(fixed, parse_float=Decimal)
        
    except Exception as e:
        print(f"Error extracting page {page_num}: {e}")
        return {
            "success": False,
            "error": str(e),
            "page": page_num,
            "transactions": []
        }

def merge_page_results(page_results: List[Dict[str, Any]]) -> Dict[str, Any]:
    """
    Intelligently merge results from multiple pages.
    """
    if not page_results:
        return {"success": False, "error": "No page results"}
    
    # Start with first page for statement-level info
    merged = {}
    all_transactions = []
    
    # Collect metadata from first page with complete info
    for page_result in page_results:
        if not merged:
            # Copy non-transaction fields from first result
            merged = {k: v for k, v in page_result.items() if k != "transactions"}
        
        # Collect transactions from all pages
        if "transactions" in page_result:
            all_transactions.extend(page_result["transactions"])
        
        # Update summary if found on later pages (usually last page has totals)
        if "summary" in page_result and page_result.get("summary"):
            merged["summary"] = page_result["summary"]
    
    # Add combined transactions
    merged["transactions"] = all_transactions
    merged["total_pages_processed"] = len(page_results)
    merged["total_transactions"] = len(all_transactions)
    
    return merged

def extract_multi_page_statement(pages: List[str], client_id: str, document_id: str) -> Dict[str, Any]:
    """
    Process each page and merge results.
    """
    total_pages = len(pages)
    print(f"Processing {total_pages} pages")
    
    page_results = []
    
    for i, page_text in enumerate(pages):
        page_num = i + 1
        print(f"Extracting page {page_num}/{total_pages} ({len(page_text)} chars)")
        
        result = extract_page_with_openai(page_text, page_num, total_pages)
        page_results.append(result)
        
        # Save individual page result
        page_key = f"artifacts/structured/{client_id}/{document_id}_page{page_num}.json"
        _write_artifact_json(ARTIFACTS_BUCKET, page_key, result)
    
    # Merge all pages
    final_result = merge_page_results(page_results)
    
    return final_result

# ---------- Lambda handler ----------
def handler(event, context):
    _require_env()
    results: List[Dict[str, Any]] = []

    for record in event.get("Records", []):
        doc_id, stmt_id = None, None
        try:
            payload = json.loads(record.get("body") or "{}")
            for k in ("document_id", "client_id", "s3_bucket", "s3_key"):
                if k not in payload:
                    raise ValueError(f"Missing field '{k}'")

            bucket, key = payload["s3_bucket"], payload["s3_key"]
            S3.head_object(Bucket=bucket, Key=key)

            _put_document_initial(payload)
            stmt_id = _put_statement_placeholder(payload)
            doc_id = payload["document_id"]

            _update_doc(doc_id, "OCR_IN_PROGRESS")
            _update_stmt(stmt_id, "OCR_IN_PROGRESS")

            # OCR page by page
            ctype = _guess_content_type(bucket, key)
            
            if ctype in SYNC_TYPES:
                pages = _textract_sync_per_page(bucket, key)
            elif ctype in ASYNC_TYPES:
                pages = _textract_async_per_page(bucket, key)
            else:
                raise ValueError(f"Unsupported content type: {ctype}")
            
            print(f"OCR complete: {len(pages)} pages extracted")
            
            # Save combined OCR text with page markers
            ocr_text = "\n\n--- PAGE BREAK ---\n\n".join(
                [f"=== PAGE {i+1} ===\n{page}" for i, page in enumerate(pages)]
            )
            ocr_key = f"artifacts/ocr/{payload['client_id']}/{doc_id}.txt"
            _write_artifact_text(ARTIFACTS_BUCKET, ocr_key, ocr_text)

            _update_doc(doc_id, "EXTRACTING")
            _update_stmt(stmt_id, "EXTRACTING")

            # Extract data page by page
            gpt_result = extract_multi_page_statement(
                pages, 
                payload["client_id"], 
                doc_id
            )

            # Save final merged result
            json_key = f"artifacts/structured/{payload['client_id']}/{doc_id}_final.json"
            _write_artifact_json(ARTIFACTS_BUCKET, json_key, gpt_result)

            # Batch write transactions
            transactions = gpt_result.get("transactions", [])
            _batch_write_transactions(transactions, stmt_id, payload["client_id"])

            # Update statement with extracted data
            stmt_update = {
                "ocr_text_s3_key": ocr_key, 
                "structured_key": json_key,
                "total_pages": len(pages),
                "transaction_count": len(transactions)
            }
            
            # Add statement-level fields if present
            if "account_number" in gpt_result:
                stmt_update["account_number"] = gpt_result["account_number"]
            if "bank_name" in gpt_result:
                stmt_update["bank_name"] = gpt_result["bank_name"]
            if "account_holder_name" in gpt_result:
                stmt_update["account_holder_name"] = gpt_result["account_holder_name"]
            
            # Add summary data
            summary = gpt_result.get("summary", {})
            if summary:
                if "opening_balance" in summary:
                    stmt_update["opening_balance"] = _floats_to_decimal(summary["opening_balance"])
                if "closing_balance" in summary:
                    stmt_update["closing_balance"] = _floats_to_decimal(summary["closing_balance"])
                if "total_deposits" in summary:
                    stmt_update["total_credits"] = _floats_to_decimal(summary["total_deposits"])
                if "total_withdrawals" in summary:
                    stmt_update["total_debits"] = _floats_to_decimal(summary["total_withdrawals"])
            
            # Add statement period
            period = gpt_result.get("statement_period", {})
            if period:
                if "start_date" in period:
                    stmt_update["statement_period_start"] = period["start_date"]
                if "end_date" in period:
                    stmt_update["statement_period_end"] = period["end_date"]

            _update_doc(doc_id, "EXTRACTED", stmt_update)
            _update_stmt(stmt_id, "EXTRACTED", stmt_update)

            results.append({
                "ok": True, 
                "document_id": doc_id, 
                "statement_id": stmt_id,
                "total_pages": len(pages),
                "total_transactions": len(transactions),
                "ocr_key": ocr_key,
                "json_key": json_key
            })

        except Exception as e:
            error_msg = str(e)[:1000]
            print(f"Error processing document: {error_msg}")
            
            if doc_id:
                _update_doc(doc_id, "FAILED", {"error": error_msg})
            if stmt_id:
                _update_stmt(stmt_id, "FAILED", {"error": error_msg})
            
            results.append({
                "ok": False, 
                "error": error_msg, 
                "record": record.get("messageId")
            })

    print(json.dumps({"time": now_iso(), "processed": results}, default=str))
    return {"statusCode": 200, "results": results}