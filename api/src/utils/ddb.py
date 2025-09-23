# src/utils/ddb.py
import json, base64
from decimal import Decimal
import boto3
from boto3.dynamodb.conditions import Key, Attr

from ..config.settings import settings

DDB = boto3.resource("dynamodb")

# Use settings.* instead of os.environ
TBL_CLIENTS      = DDB.Table(settings.CLIENTS_TABLE)
TBL_DOCUMENTS    = DDB.Table(settings.DOCUMENTS_TABLE)
TBL_STATEMENTS   = DDB.Table(settings.STATEMENTS_TABLE)
TBL_TRANSACTIONS = DDB.Table(settings.TRANSACTIONS_TABLE)

def dec2float(x):
    if isinstance(x, list):  
        return [dec2float(i) for i in x]
    if isinstance(x, dict):  
        return {k: dec2float(v) for k, v in x.items()}
    if isinstance(x, Decimal): 
        return float(x)
    return x

def enc_cursor(lek: dict | None):
    if not lek: return None
    return base64.b64encode(json.dumps(lek).encode()).decode()

def dec_cursor(cur: str | None):
    if not cur: return None
    return json.loads(base64.b64decode(cur.encode()).decode())
# src/utils/ddb.py  (add these helpers)
def ddb_scan(table, *, limit: int, cursor: str | None = None, **extra):
    kwargs = {"Limit": limit, **extra}
    lek = dec_cursor(cursor)
    if lek:
        kwargs["ExclusiveStartKey"] = lek
    return table.scan(**kwargs)

def ddb_query(table, *, key_expr, limit: int, cursor: str | None = None,
              index_name: str | None = None, scan_index_forward: bool = False, **extra):
    kwargs = {
        "KeyConditionExpression": key_expr,
        "Limit": limit,
        "ScanIndexForward": scan_index_forward,
        **extra
    }
    if index_name:
        kwargs["IndexName"] = index_name
    lek = dec_cursor(cursor)
    if lek:
        kwargs["ExclusiveStartKey"] = lek
    return table.query(**kwargs)
