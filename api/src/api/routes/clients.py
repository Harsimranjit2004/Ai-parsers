# src/api/routes/clients.py
from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field, EmailStr, constr
from datetime import datetime, timezone
from typing import Optional, List
from boto3.dynamodb.conditions import Key, Attr

from ...utils.ddb import (
    TBL_CLIENTS,
    TBL_DOCUMENTS,
    TBL_STATEMENTS,
    dec2float,
    enc_cursor,
    dec_cursor,
    ddb_scan,      # if you added the helper
    # ddb_query    # (optional) if/when you switch to GSI queries
)


router = APIRouter(prefix="/clients", tags=["clients"])

class CreateClient(BaseModel):
    client_id: constr(strip_whitespace=True, min_length=2)
    display_name: constr(strip_whitespace=True, min_length=1)
    email: Optional[EmailStr] = None
    phone: Optional[str] = None
    tags: Optional[List[str]] = None
    status: str = "ACTIVE"

@router.post("", status_code=201)
def create_client(body: CreateClient):
    now = datetime.now(timezone.utc).isoformat()
    item = {
        "client_id": body.client_id,
        "display_name": body.display_name,
        "email": body.email,
        "phone": body.phone,
        "tags": body.tags or [],
        "status": body.status,
        "created_at": now,
        "updated_at": now,
        "last_activity_at": now,
        "stats": {"documents": 0, "statements": 0, "transactions": 0}
    }
    try:
        TBL_CLIENTS.put_item(
            Item=item,
            ConditionExpression="attribute_not_exists(client_id)"
        )
    except Exception:
        raise HTTPException(409, "client_id already exists")
    return item

@router.get("")
def list_clients(limit: int = Query(50, ge=1, le=200), cursor: Optional[str] = None,
                 search: Optional[str] = None, status: Optional[str] = None):
    q = ddb_scan(TBL_CLIENTS, limit=limit, cursor=cursor)  # ← no ExclusiveStartKey=None anymore
    items = q.get("Items", [])
    if status:
        items = [i for i in items if i.get("status") == status]
    if search:
        s = search.lower()
        items = [i for i in items if s in (i.get("display_name","")+i.get("email","")+i.get("client_id","")).lower()]
    return {"items": dec2float(items), "next_cursor": enc_cursor(q.get("LastEvaluatedKey"))}

@router.get("/{client_id}")
def get_client(client_id: str):
    r = TBL_CLIENTS.get_item(Key={"client_id": client_id})
    it = r.get("Item")
    if not it:
        raise HTTPException(404, "Client not found")
    return dec2float(it)

@router.get("/{client_id}/documents")
def client_documents(
    client_id: str,
    limit: int = Query(50, ge=1, le=200),
    cursor: Optional[str] = None,
    status: Optional[str] = None,
):
    # If you have GSI `client-documents-index` (PK=client_id, SK=created_at), switch to query().
    # q = TBL_DOCUMENTS.scan(Limit=limit, ExclusiveStartKey=dec_cursor(cursor) or None)
    # ✅ CORRECT (alternative)
    scan_params = {"Limit": limit}
    if cursor and dec_cursor(cursor):
        scan_params["ExclusiveStartKey"] = dec_cursor(cursor)

    q = TBL_DOCUMENTS.scan(**scan_params)
    items = [i for i in q.get("Items", []) if i.get("client_id")==client_id]
    if status:
        items = [i for i in items if i.get("status")==status]
    items.sort(key=lambda x: x.get("created_at",""), reverse=True)
    return {"items": dec2float(items), "next_cursor": enc_cursor(q.get("LastEvaluatedKey"))}


@router.get("/{client_id}/statements")
def client_statements(
    client_id: str,
    limit: int = Query(50, ge=1, le=200),
    cursor: Optional[str] = None,
    date_from: Optional[str] = None,
    date_to: Optional[str] = None,
):
    # SCAN (for now). When GSIs exist, switch to query(IndexName=...).
    kwargs = {"Limit": limit}
    lek = dec_cursor(cursor)
    if lek:
        kwargs["ExclusiveStartKey"] = lek

    q = TBL_STATEMENTS.scan(**kwargs)

    items = [i for i in q.get("Items", []) if i.get("client_id") == client_id]

    if date_from or date_to:
        def in_rng(it):
            pe = it.get("period_end")
            return (not date_from or (pe and pe >= date_from)) and (not date_to or (pe and pe <= date_to))
        items = [i for i in items if in_rng(i)]

    # present newest first
    items.sort(key=lambda x: (x.get("period_end") or x.get("created_at", "")), reverse=True)

    return {"items": dec2float(items), "next_cursor": enc_cursor(q.get("LastEvaluatedKey"))}