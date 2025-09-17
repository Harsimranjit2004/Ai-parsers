# api/lambdas/processor_handler.py
import json, os, time, mimetypes
from datetime import datetime, timezone
from decimal import Decimal

import boto3
from botocore.exceptions import ClientError
def _clean_key(k: str) -> str:
    s = str(k).replace("\ufeff", "").strip()
    if (s.startswith('"') and s.endswith('"')) or (s.startswith("'") and s.endswith("'")):
        s = s[1:-1]
    return s

def _normalize_keys(obj):
    if isinstance(obj, dict):
        return {_clean_key(k): _normalize_keys(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_normalize_keys(x) for x in obj]
    return obj

def _get_any(d: dict, key: str, default=None):
    if key in d:
        return d[key]
    target = _clean_key(key)
    for k, v in d.items():
        if isinstance(k, str) and _clean_key(k) == target:
            return v
    return default

# --- AWS Clients/Resources (module-level, reused across invocations)
DDB = boto3.resource("dynamodb")
S3 = boto3.client("s3")
TEXTRACT = boto3.client("textract")

# Optional, created lazily
_bedrock = None

# --- Env
DOCS_TABLE = os.environ.get("DOCUMENTS_TABLE")
STATEMENTS_TABLE = os.environ.get("STATEMENTS_TABLE")
TRANSACTIONS_TABLE = os.environ.get("TRANSACTIONS_TABLE", "broker-transactions")
ARTIFACTS_BUCKET = os.environ.get("ARTIFACTS_BUCKET") or os.environ.get("DOCUMENTS_BUCKET")

LLM_PROVIDER = os.environ.get("LLM_PROVIDER", "bedrock")
BEDROCK_MODEL_ID = os.environ.get("BEDROCK_MODEL_ID")

# --- Tables
docs_tbl = DDB.Table(DOCS_TABLE) if DOCS_TABLE else None
stmts_tbl = DDB.Table(STATEMENTS_TABLE) if STATEMENTS_TABLE else None
tx_tbl = DDB.Table(TRANSACTIONS_TABLE)

# --- Content types: sync vs async
SYNC_TYPES  = {"image/jpeg", "image/png"}
ASYNC_TYPES = {"application/pdf", "image/tiff"}

# --- Logging helper
LOG_TS = lambda: datetime.now(timezone.utc).isoformat()

# --- Prompt for LLM extraction
PROMPT = """
You are an information extraction engine. Given noisy OCR text from a bank statement, output a SINGLE JSON object ONLY (no prose, no code fences, no comments) that EXACTLY matches this schema and constraints:

{
  "name": "bank_statement",
  "description": "Extract structured data from bank statements",
  "version": "1.1",
  "document_name": string | null,          // if present in OCR; else null
  "account_number": string | null,         // digits/spaces/dashes only; else null
  "account_holder_name": string | null,    // if clearly present near header; else null
  "bank_name": string | null,              // e.g., "TD", "RBC", "CIBC", "BMO", "Scotiabank", "Tangerine", "Simplii"; else null
  "statement_period": {
    "start_date": "YYYY-MM-DD" | null,
    "end_date":   "YYYY-MM-DD" | null
  },
  "opening_balance": number | null,
  "closing_balance": number | null,
  "total_credits": number | null,          // sum of deposits if available/derivable; else null
  "total_debits": number | null,           // sum of withdrawals if available/derivable; else null
  "currency": "CAD" | "USD" | "EUR" | "GBP" | "OTHER" | null,
  "transactions": [
    {
      "date": "YYYY-MM-DD" | null,         // infer year from statement/header; handle "Jun 17" → "YYYY-06-17"
      "raw_description": string | null,     // the full line as seen in OCR
      "deposit_amount": number | null,      // > 0 only for deposits; otherwise null
      "withdrawal_amount": number | null,   // > 0 only for withdrawals; otherwise null
      "amount": number | null,              // absolute value of the non-null field above
      "signed_amount": number | null,       // positive for deposits, negative for withdrawals
      "type": "credit" | "debit" | null,    // credit = deposit, debit = withdrawal
      "balance": number | null,             // running balance after this txn, if visible
      "reference_number": string | null
    }
  ]
}

STRICT OUTPUT RULES
- Output valid JSON ONLY. No markdown fences, no extraneous text.
- Use the exact keys shown (no added keys, no missing keys), with no surrounding quotes or whitespace in keys.
- Numbers are plain JSON numbers (no commas, no currency symbols).
- Dates must be ISO 8601 "YYYY-MM-DD". If only "Jun 17" is visible, infer the correct year from the statement/header or from other dated lines in the document.
- If a field cannot be determined with high confidence, set it to null.

PERIOD & DATES
- "statement_period.start_date" and "end_date" must come from the statement header/period lines (e.g., “Statement period”, “From ... to ...”, “For period ...”). 
- If the period header cannot be found, infer: start_date = earliest transaction date, end_date = latest transaction date.
- DO NOT use addresses/merchant text (e.g., “Etobicoke ONCA”) as dates.
- Normalize month names/abbreviations (Jan–Dec) to month numbers (01–12).

CURRENCY
- Detect from header/logos/symbols if possible. If unknown and the statement is Canadian, default to "CAD". Otherwise null.
- Do NOT infer currency from location strings like "ONCA".

OPENING/CLOSING BALANCE
- Prefer explicit “Opening balance” / “Closing balance” lines. If not found but a reliable first/last running balance exists, use that. Otherwise null.

CLASSIFYING EACH TRANSACTION (deposit vs withdrawal)
Use ALL of these signals; if they disagree, prefer the RUNNING BALANCE delta:
1) RUNNING BALANCE DELTA (most reliable when available):
   - If balance decreases relative to the previous balance, it’s a withdrawal (debit).
   - If balance increases, it’s a deposit (credit).
2) KEYWORDS (case-insensitive):
   - Deposits/credits: "Deposit", "Payroll", "GST", "Interac E-Transfer" when labeled as deposit, "Refund", "Error correction" if it increases balance, "Reversal" increasing balance.
   - Withdrawals/debits: "Withdrawal", "Point of sale purchase", "POS", "Apos", "Opos", "Debit purchase", "ATM", "Fee", "Charge", "Transfer to", "MB-Transfer to Credit Card", "Bill Payment", "Purchase", "Pre-authorized payment", "Subscription", "Interac E-Transfer" when labeled as withdrawal.
3) COLUMN HINTS:
   - If separate columns exist for deposit and withdrawal, fill ONLY the one that has a value; set the other to null.
4) CONSISTENCY:
   - Exactly one of "deposit_amount" or "withdrawal_amount" must be non-null per transaction. The other must be null.
   - "amount" is the absolute value of the non-null field.
   - "signed_amount" is positive for deposits, negative for withdrawals.
   - "type" is "credit" for deposits, "debit" for withdrawals.
5) ERROR/REVERSAL LINES:
   - If "Error correction" or "Reversal" increases balance, treat as a deposit/credit; if it decreases balance, treat as withdrawal/debit.
6) AMOUNT NORMALIZATION:
   - Remove thousands separators (e.g., "1,138.80" → 1138.8). Convert all to numbers.

DATES PER TRANSACTION
- Convert formats like "Jun 17" → "YYYY-06-17" using the inferred year from statement/header.
- If a transaction date is unreadable, set it to null (do NOT guess a day).

REFERENCE NUMBER
- If a reference/confirmation number is present (digits/letters), include it; otherwise null.

QUALITY CHECKS
- If totals are provided on the statement, prefer those. If not, compute:
  - total_credits = sum of all deposit_amount values.
  - total_debits  = sum of all withdrawal_amount values.
- Ensure opening_balance + total_credits - total_debits ≈ closing_balance when possible. If they conflict due to OCR noise, still fill fields but do not fabricate numbers.

Return ONLY the JSON object. Do not wrap in backticks. Do not explain.

OCR TEXT:
<<<
{ocr_text}
>>>
"""


# ---------- Utility & normalization ----------

def _to_dec(n):
    return None if n is None else Decimal(str(n))

def _clean_key(k: str) -> str:
    s = str(k).replace("\ufeff", "").strip()
    if (s.startswith('"') and s.endswith('"')) or (s.startswith("'") and s.endswith("'")):
        s = s[1:-1]
    return s

def _normalize_keys(obj):
    if isinstance(obj, dict):
        return {_clean_key(k): _normalize_keys(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_normalize_keys(x) for x in obj]
    return obj

def _get_any(d: dict, key: str, default=None):
    if key in d:
        return d[key]
    target = _clean_key(key)
    for k, v in d.items():
        if isinstance(k, str) and _clean_key(k) == target:
            return v
    return default

# ---------- Bedrock / LLM ----------

def _invoke_bedrock(prompt: str) -> str:
    global _bedrock
    if _bedrock is None:
        # region: choose same as Lambda unless you need a specific one
        _bedrock = boto3.client("bedrock-runtime")
    body = {
        "anthropic_version": "bedrock-2023-05-31",
        "messages": [{"role": "user", "content": [{"type": "text", "text": prompt}]}],
        "max_tokens": 2000,
        "temperature": 0
    }
    resp = _bedrock.invoke_model(
        modelId=BEDROCK_MODEL_ID,
        body=json.dumps(body).encode("utf-8"),
        contentType="application/json",
        accept="application/json",
    )
    payload = json.loads(resp["body"].read())
    parts = payload.get("content", [])
    return "".join(p.get("text", "") for p in parts if p.get("type") == "text")
def _extract_with_llm(ocr_text: str) -> dict:
    if LLM_PROVIDER != "bedrock":
        raise RuntimeError("Only bedrock path enabled in this build")

    raw = _invoke_bedrock(PROMPT.format(ocr_text=ocr_text)).strip().strip("`")
    s, e = raw.find("{"), raw.rfind("}")
    if s >= 0 and e > s:
        raw = raw[s:e+1]

    # 1) parse + normalize keys
    data = json.loads(raw)
    data = _normalize_keys(data)  # uses your helpers

    # 2) top-level fields (support BOTH schemas)
    period = _normalize_keys(_get_any(data, "statement_period") or {})
    period_start = _get_any(data, "period_start") or _get_any(period, "start_date")
    period_end   = _get_any(data, "period_end")   or _get_any(period, "end_date")

    opening_balance = _to_dec(_get_any(data, "opening_balance"))
    closing_balance = _to_dec(_get_any(data, "closing_balance"))
    currency = (_get_any(data, "currency") or None)
    if isinstance(currency, str):
        currency = currency.strip().upper() or None

    # 3) transactions → internal {date, amount, type, description, raw_description}
    txs_out = []
    for t in _normalize_keys(_get_any(data, "transactions") or []):
        dep  = _get_any(t, "deposit_amount")
        wd   = _get_any(t, "withdrawal_amount")
        amt  = _get_any(t, "amount")          # absolute, if provided
        sgn  = _get_any(t, "signed_amount")   # +/-
        typ  = (_get_any(t, "type") or "").lower() or None
        rawd = _get_any(t, "raw_description") or _get_any(t, "description")

        # coerce numbers
        dep = _to_dec(dep) if dep not in (None, "") else None
        wd  = _to_dec(wd)  if wd  not in (None, "") else None
        amt = _to_dec(amt) if amt not in (None, "") else None
        sgn = _to_dec(sgn) if sgn not in (None, "") else None

        # Decide type/amount
        if dep and not wd:
            typ = "credit"
            amt = dep
        elif wd and not dep:
            typ = "debit"
            amt = wd
        elif sgn is not None:
            typ = "credit" if sgn >= 0 else "debit"
            amt = abs(sgn)
        elif amt is not None and typ in ("credit", "debit"):
            pass
        else:
            # last-resort keyword inference from raw_description
            txt = (rawd or "").lower()
            if any(k in txt for k in ["withdrawal", "point of sale", "purchase", "apos", "opos", "debit", "fee", "charge", "transfer to", "mb-transfer to", "bill payment", "subscription"]):
                typ = "debit"
            elif any(k in txt for k in ["deposit", "payroll", "gst", "refund", "error correction", "reversal", "interac e-transfer"]):
                typ = "credit"

        txs_out.append({
            "date": _get_any(t, "date"),
            "amount": amt,                     # Decimal or None
            "type": typ,                       # "credit"/"debit"/None
            "description": _get_any(t, "description"),
            "raw_description": rawd,
        })

    # 4) ensure required keys exist for downstream code
    out = {
        "period_start": period_start,
        "period_end": period_end,
        "opening_balance": opening_balance,
        "closing_balance": closing_balance,
        "currency": currency,
        "transactions": txs_out,
    }

    # 5) backfill defaults
    for k in ["period_start","period_end","opening_balance","closing_balance","currency","transactions"]:
        out.setdefault(k, None if k != "transactions" else [])

    # 6) keep your original balance coercion
    for k in ["opening_balance","closing_balance"]:
        if out[k] is not None:
            out[k] = _to_dec(out[k])

    return out


# ---------- DynamoDB helpers ----------

def _ensure_tables():
    missing = [n for n, v in [
        ("DOCUMENTS_TABLE", DOCS_TABLE),
        ("STATEMENTS_TABLE", STATEMENTS_TABLE),
        ("ARTIFACTS_BUCKET", ARTIFACTS_BUCKET),
    ] if not v]
    if missing:
        raise RuntimeError(f"Missing required env vars: {', '.join(missing)}")

def _upsert_document_status(payload: dict):
    item = {
        "document_id": payload["document_id"],
        "client_id": payload["client_id"],
        "created_at": payload.get("created_at", LOG_TS()),
        "updated_at": LOG_TS(),
        "status": "RECEIVED",
        "s3_bucket": payload["s3_bucket"],
        "s3_key": payload["s3_key"],
        "source": payload.get("source", "manual"),
    }
    docs_tbl.put_item(Item=item)
    return item

def _create_placeholder_statement(payload: dict):
    statement_id = payload.get("statement_id") or payload["document_id"]
    item = {
        "statement_id": statement_id,
        "document_id": payload["document_id"],
        "client_id": payload["client_id"],
        "created_at": LOG_TS(),
        "updated_at": LOG_TS(),
        "status": "PENDING_OCR",
    }
    stmts_tbl.put_item(Item=item)
    return item

def _set_doc_status(document_id: str, status: str, extra: dict | None = None):
    expr_names = {"#st": "status"}
    expr_vals = {":s": status, ":u": LOG_TS()}
    update_expr = "SET #st=:s, updated_at=:u"
    if extra:
        for k, v in extra.items():
            name = f"#{k}"
            val = f":{k}"
            expr_names[name] = k
            expr_vals[val] = v
            update_expr += f", {name}={val}"
    docs_tbl.update_item(
        Key={"document_id": document_id},
        UpdateExpression=update_expr,
        ExpressionAttributeNames=expr_names,
        ExpressionAttributeValues=expr_vals,
    )

def _set_stmt_status(statement_id: str, status: str, extra: dict | None = None):
    expr_names = {"#st": "status"}
    expr_vals = {":s": status, ":u": LOG_TS()}
    update_expr = "SET #st=:s, updated_at=:u"
    if extra:
        for k, v in extra.items():
            name = f"#{k}"
            val = f":{k}"
            expr_names[name] = k
            expr_vals[val] = v
            update_expr += f", {name}={val}"
    stmts_tbl.update_item(
        Key={"statement_id": statement_id},
        UpdateExpression=update_expr,
        ExpressionAttributeNames=expr_names,
        ExpressionAttributeValues=expr_vals,
    )

# ---------- S3 / Textract ----------

def _guess_content_type(bucket: str, key: str) -> str:
    try:
        head = S3.head_object(Bucket=bucket, Key=key)
        ctype = (head.get("ContentType") or "").lower()
        if ctype:
            return ctype
    except ClientError:
        pass
    ctype, _ = mimetypes.guess_type(key)
    return (ctype or "").lower()

def _textract_sync(bucket: str, key: str) -> str:
    resp = TEXTRACT.detect_document_text(Document={"S3Object": {"Bucket": bucket, "Name": key}})
    lines = [b["Text"] for b in resp.get("Blocks", []) if b.get("BlockType") == "LINE" and "Text" in b]
    return "\n".join(lines)

def _textract_async(bucket: str, key: str, poll_delay: float = 2.0, max_wait_s: int = 900) -> str:
    start = TEXTRACT.start_document_text_detection(
        DocumentLocation={"S3Object": {"Bucket": bucket, "Name": key}}
        # If you plan to use SNS callback, add NotificationChannel here and PassRole in IAM.
    )
    job_id = start["JobId"]

    total_wait = 0.0
    blocks = []
    next_token = None

    while True:
        time.sleep(poll_delay)
        total_wait += poll_delay
        if total_wait > max_wait_s:
            raise TimeoutError(f"Textract job {job_id} timed out after {max_wait_s}s")

        params = {"JobId": job_id, "MaxResults": 1000}
        if next_token:
            params["NextToken"] = next_token
        resp = TEXTRACT.get_document_text_detection(**params)

        status = resp["JobStatus"]
        if status == "SUCCEEDED":
            page_blocks = resp.get("Blocks", [])
            blocks.extend(page_blocks)
            next_token = resp.get("NextToken")
            if not next_token:
                break
        elif status in ("FAILED", "PARTIAL_SUCCESS"):
            raise RuntimeError(f"Textract job {job_id} status={status}")
        else:
            next_token = resp.get("NextToken")
            continue

    lines = [b["Text"] for b in blocks if b.get("BlockType") == "LINE" and "Text" in b]
    return "\n".join(lines)

def _write_artifact_text(s3_bucket: str, artifact_key: str, text: str):
    S3.put_object(Bucket=s3_bucket, Key=artifact_key, Body=text.encode("utf-8"), ContentType="text/plain")

def _write_statement_and_transactions(statement_id: str, client_id: str, document_id: str, data: dict):
    _set_stmt_status(
        statement_id,
        "EXTRACTED",
        extra={
            "period_start": data.get("period_start"),
            "period_end": data.get("period_end"),
            "opening_balance": data.get("opening_balance"),
            "closing_balance": data.get("closing_balance"),
            "currency": data.get("currency"),
        }
    )
    # Insert transactions; skip rows with missing date or amount
    with tx_tbl.batch_writer() as batch:
        for i, t in enumerate(data["transactions"]):
            if not t.get("date") or t.get("amount") is None:
                continue
            tx_id = f"{statement_id}#{i:05d}"
            batch.put_item(Item={
                "statement_id": statement_id,
                "transaction_id": tx_id,
                "transaction_date": t["date"],
                "amount": t["amount"],           # Decimal
                "type": t.get("type"),
                "description": t.get("description"),
                "raw_description": t.get("raw_description"),
                "document_id": document_id,
                "client_id": client_id,
            })

# ---------- Main handler ----------

def handler(event, context):
    _ensure_tables()
    results = []

    for record in event.get("Records", []):
        try:
            body = record.get("body")
            payload = json.loads(body) if isinstance(body, str) else (body or {})
            for key in ("document_id", "client_id", "s3_bucket", "s3_key"):
                if key not in payload:
                    raise ValueError(f"Missing required field '{key}' in payload")

            # 1) Upserts
            _upsert_document_status(payload)
            stmt_item = _create_placeholder_statement(payload)
            document_id = payload["document_id"]
            statement_id = stmt_item["statement_id"]

            # 2) Mark in-progress
            _set_doc_status(document_id, "OCR_IN_PROGRESS")
            _set_stmt_status(statement_id, "OCR_IN_PROGRESS")

            # 3) Route based on content type
            bucket = payload["s3_bucket"]
            key = payload["s3_key"]
            ctype = _guess_content_type(bucket, key)

            if ctype in SYNC_TYPES:
                ocr_text = _textract_sync(bucket, key)
            elif ctype in ASYNC_TYPES:
                ocr_text = _textract_async(bucket, key)
            else:
                raise ValueError(f"Unsupported ContentType for Textract: {ctype or 'UNKNOWN'}")

            # 4) Write artifact & update status
            artifact_key = f"artifacts/ocr/{payload['client_id']}/{payload['document_id']}.txt"
            _write_artifact_text(ARTIFACTS_BUCKET, artifact_key, ocr_text)

            _set_doc_status(document_id, "PROCESSING", extra={"ocr_text_s3_key": artifact_key})
            _set_stmt_status(statement_id, "OCR_COMPLETE", extra={"ocr_text_s3_key": artifact_key})

            # 5) LLM extraction
            try:
                data = _extract_with_llm(ocr_text)

                # Validate required fields; fail early with helpful context
                required = ["period_start", "period_end", "opening_balance", "closing_balance"]
                missing = [k for k in required if data.get(k) in (None, "")]
                if missing:
                    keys_preview = ", ".join(repr(k) for k in data.keys())
                    raise KeyError(f"Missing required fields {missing}. Available top-level keys: {keys_preview}")
                required = ["period_start", "period_end", "opening_balance", "closing_balance"]
                missing = [k for k in required if (data.get(k) in (None, ""))]
                if missing:
                    keys_preview = ", ".join(repr(k) for k in data.keys())
                    raise KeyError(f"Missing required fields {missing}. Available keys: {keys_preview}")

                _write_statement_and_transactions(statement_id, payload["client_id"], document_id, data)
            except Exception as llm_e:
                _set_stmt_status(statement_id, "EXTRACT_ERROR", extra={"error": str(llm_e)[:1000]})
                raise  # surface to logs/results

            results.append({
                "ok": True,
                "document_id": document_id,
                "statement_id": statement_id,
                "ocr_text_key": artifact_key,
                "content_type": ctype,
            })

        except Exception as e:
            try:
                if "payload" in locals():
                    if "document_id" in payload:
                        _set_doc_status(payload["document_id"], "FAILED", extra={"error": str(e)})
                    # Use existing statement_id if present; otherwise use document_id as key
                    _set_stmt_status(payload.get("statement_id") or payload.get("document_id", "UNKNOWN"), "FAILED", extra={"error": str(e)})
            except Exception:
                pass
            results.append({"ok": False, "error": str(e), "record": record.get("messageId")})

    print(json.dumps({"time": LOG_TS(), "processed": results}, default=str))
    return {"statusCode": 200, "results": results}

# ---------- Writes (statements + transactions) ----------
