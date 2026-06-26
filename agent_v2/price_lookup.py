import re
import sqlite3
from config import PRICE_DB_PATH


def lookup_price(model_number: str) -> dict | None:
    conn = sqlite3.connect(PRICE_DB_PATH)
    cur = conn.cursor()

    row = _query_by_model(cur, model_number)

    if not row:
        match = re.match(r'^([一-鿿]+)(.+)$', model_number)
        if match:
            brand_hint, model_part = match.group(1), match.group(2).strip()
            row = _query_by_brand_and_model(cur, brand_hint, model_part)

    if not row:
        normalized = model_number.replace(" ", "").replace("-", "").replace("_", "").upper()
        cur.execute("""
            SELECT b.brand_name, bi.item_name, bi.model, bi.spec, bi.key_features,
                   bcp.supply_price, bcp.sales_status
            FROM brand_item bi
            JOIN brand b ON bi.brand_id = b.id
            JOIN brand_current_price bcp ON bcp.brand_item_id = bi.id
            WHERE REPLACE(REPLACE(REPLACE(UPPER(bi.model), '-', ''), ' ', ''), '_', '') = ?
               OR REPLACE(REPLACE(REPLACE(UPPER(bi.factory_model), '-', ''), ' ', ''), '_', '') = ?
            LIMIT 1
        """, (normalized, normalized))
        row = cur.fetchone()

    conn.close()
    if not row:
        return None
    brand_name, item_name, model, spec, key_features, supply_price, sales_status = row
    if sales_status == "DISCONTINUED":
        return {"brand": brand_name, "name": item_name or spec or model,
                "price": supply_price, "supplier": f"{brand_name}官方", "status": "停产"}
    return {"brand": brand_name, "name": item_name or spec or model,
            "price": supply_price, "supplier": f"{brand_name}官方", "status": "在售"}


def search_alternatives(brand: str = "", category: str = "", model_prefix: str = "") -> list[dict]:
    """根据品牌、品类关键词或型号前缀搜索替代产品，返回最多5个结果"""
    conn = sqlite3.connect(PRICE_DB_PATH)
    cur = conn.cursor()

    conditions = []
    params = []
    if brand:
        conditions.append("b.brand_name LIKE ?")
        params.append(f"%{brand}%")
    if category:
        conditions.append("(bi.item_name LIKE ? OR bi.spec LIKE ? OR bi.key_features LIKE ?)")
        params.extend([f"%{category}%", f"%{category}%", f"%{category}%"])
    if model_prefix:
        conditions.append("(bi.model LIKE ? OR bi.factory_model LIKE ?)")
        params.extend([f"%{model_prefix}%", f"%{model_prefix}%"])

    if not conditions:
        conn.close()
        return []

    where_clause = " OR ".join(conditions)
    cur.execute(f"""
        SELECT b.brand_name, bi.item_name, bi.model, bi.spec,
               bcp.supply_price, bcp.sales_status
        FROM brand_item bi
        JOIN brand b ON bi.brand_id = b.id
        JOIN brand_current_price bcp ON bcp.brand_item_id = bi.id
        WHERE ({where_clause}) AND bcp.sales_status != 'DISCONTINUED'
        ORDER BY bcp.supply_price ASC
        LIMIT 5
    """, params)
    rows = cur.fetchall()
    conn.close()

    results = []
    for row in rows:
        brand_name, item_name, model, spec, supply_price, status = row
        results.append({
            "brand": brand_name,
            "name": item_name or spec or model,
            "model": model,
            "price": supply_price,
            "supplier": f"{brand_name}官方",
        })
    return results


def _query_by_model(cur, model_number: str):
    cur.execute("""
        SELECT b.brand_name, bi.item_name, bi.model, bi.spec, bi.key_features,
               bcp.supply_price, bcp.sales_status
        FROM brand_item bi
        JOIN brand b ON bi.brand_id = b.id
        JOIN brand_current_price bcp ON bcp.brand_item_id = bi.id
        WHERE bi.model = ? OR bi.factory_model = ?
        LIMIT 1
    """, (model_number, model_number))
    return cur.fetchone()


def _query_by_brand_and_model(cur, brand_hint: str, model_part: str):
    cur.execute("""
        SELECT b.brand_name, bi.item_name, bi.model, bi.spec, bi.key_features,
               bcp.supply_price, bcp.sales_status
        FROM brand_item bi
        JOIN brand b ON bi.brand_id = b.id
        JOIN brand_current_price bcp ON bcp.brand_item_id = bi.id
        WHERE b.brand_name LIKE ? AND (bi.model = ? OR bi.factory_model = ?)
        LIMIT 1
    """, (f"%{brand_hint}%", model_part, model_part))
    return cur.fetchone()

