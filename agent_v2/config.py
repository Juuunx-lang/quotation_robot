import os

ANTHROPIC_BASE_URL = os.environ.get("ANTHROPIC_BASE_URL", "https://api.anthropic.com")
ANTHROPIC_API_KEY = os.environ.get("ANTHROPIC_API_KEY", "")
MODEL = os.environ.get("MODEL", "claude-3-5-haiku-latest")
FILTER_MODEL = os.environ.get("FILTER_MODEL", "claude-3-5-haiku-latest")

WTAPI_BASE_URL = os.environ.get("WTAPI_BASE_URL", "http://localhost:9000")
WTAPI_APP_ID = os.environ.get("WTAPI_APP_ID", "")
WTAPI_TOKEN = os.environ.get("WTAPI_TOKEN", "")

PRICE_DB_PATH = os.environ.get(
    "PRICE_DB_PATH",
    os.path.join(os.path.dirname(__file__), "data", "brand_item_price", "price.db"),
)
SESSIONS_DIR = os.environ.get("SESSIONS_DIR", os.path.join(os.path.dirname(__file__), "sessions"))
PENDING_FILE = os.path.join(SESSIONS_DIR, "pending.json")

BUSINESS_SILENCE_TIMEOUT = int(os.environ.get("BUSINESS_SILENCE_TIMEOUT", "15"))
BUSINESS_MAX_WAIT = int(os.environ.get("BUSINESS_MAX_WAIT", "180"))
BUSINESS_MAX_ASKS = int(os.environ.get("BUSINESS_MAX_ASKS", "1"))

SUPPLIER_SILENCE_TIMEOUT = int(os.environ.get("SUPPLIER_SILENCE_TIMEOUT", "60"))
SUPPLIER_MAX_WAIT_INITIAL = int(os.environ.get("SUPPLIER_MAX_WAIT_INITIAL", "1800"))
SUPPLIER_MAX_WAIT_FOLLOWUP = int(os.environ.get("SUPPLIER_MAX_WAIT_FOLLOWUP", "1800"))
SUPPLIER_MAX_RETRIES = int(os.environ.get("SUPPLIER_MAX_RETRIES", "1"))
SUPPLIER_REPLY_WINDOW = int(os.environ.get("SUPPLIER_REPLY_WINDOW", "300"))

INITIAL_SLICE_WAIT_SEC = int(os.environ.get("INITIAL_SLICE_WAIT_SEC", "30"))
DISPATCH_BUFFER_TTL_SEC = int(os.environ.get("DISPATCH_BUFFER_TTL_SEC", "60"))

BOT_SELF = os.environ.get("BOT_WXID", "bot_wxid")

# Replace these examples with your real supplier groups and contact ids.
SUPPLIER_CONTACTS = {
    "Acme Tools Official": {
        "wechat_group": "Acme Quote Group",
        "contacts": ["supplier_contact_wxid"],
        "group_id": "example_group_001@chatroom",
    },
    "Beta Instruments Official": {
        "wechat_group": "Beta Quote Group",
        "contacts": ["supplier_contact_wxid_2"],
        "group_id": "example_group_002@chatroom",
    },
}

GROUP_TO_SUPPLIER = {}
for _name, _info in SUPPLIER_CONTACTS.items():
    _entry = {"name": _name, "contacts": _info["contacts"]}
    GROUP_TO_SUPPLIER[_info["wechat_group"]] = _entry
    if _info.get("group_id"):
        GROUP_TO_SUPPLIER[_info["group_id"]] = _entry

