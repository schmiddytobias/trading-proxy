import os
import io
import json
import time
import logging
import urllib.parse
from concurrent.futures import ThreadPoolExecutor
from fastapi import FastAPI, Request, HTTPException
from fastapi.middleware.cors import CORSMiddleware
import yfinance as yf
import requests

from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseUpload, MediaIoBaseDownload

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("market-proxy")

app = FastAPI(title="Market Desk Proxy & Cloud Engine", version="3.8.3-TwelveData-Tradegate-GDrive-Gemini-BottomUp")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Lokaler Fallback-Pfad + Google Drive Konfiguration
PORTFOLIO_FILE = os.path.join(os.path.dirname(__file__), "portfolio_store.json")
DRIVE_FILENAME = "portfolio_store.json"
DEFAULT_GDRIVE_FOLDER_ID = "1Ty79vWzXZFJXU0MBakNoVyoFW3SVTef_"

# Historien-Cache & Twelve-Data-Konfiguration
TWELVEDATA_API_KEY = os.getenv("TWELVEDATA_API_KEY", "").strip()
HISTORY_CACHE_TTL_SEC = int(os.getenv("HISTORY_CACHE_TTL_SEC", "3600"))
_HISTORY_CACHE: dict[str, tuple[float, dict]] = {}

# Stammdaten-Mapping: WKN / Ticker / Alias -> ISIN + Offizieller Name + Yahoo-Fallback
SECURITY_MASTER_DB = {
    "NVDA": {"isin": "US67066G1040", "wkn": "918422", "name": "NVIDIA Corp.", "yahoo": "NVD.DE", "country": "USA", "sector": "Technologie", "type": "Aktie"},
    "918422": {"isin": "US67066G1040", "wkn": "918422", "name": "NVIDIA Corp.", "yahoo": "NVD.DE", "country": "USA", "sector": "Technologie", "type": "Aktie"},
    "US67066G1040": {"isin": "US67066G1040", "wkn": "918422", "name": "NVIDIA Corp.", "yahoo": "NVD.DE", "country": "USA", "sector": "Technologie", "type": "Aktie"},
    "NVD.DE": {"isin": "US67066G1040", "wkn": "918422", "name": "NVIDIA Corp.", "yahoo": "NVD.DE", "country": "USA", "sector": "Technologie", "type": "Aktie"},

    "GOOGL": {"isin": "US02079K3059", "wkn": "A14Y6F", "name": "Alphabet Inc. (Class A)", "yahoo": "ABEC.DE", "country": "USA", "sector": "Technologie", "type": "Aktie"},
    "A14Y6F": {"isin": "US02079K3059", "wkn": "A14Y6F", "name": "Alphabet Inc. (Class A)", "yahoo": "ABEC.DE", "country": "USA", "sector": "Technologie", "type": "Aktie"},
    "US02079K3059": {"isin": "US02079K3059", "wkn": "A14Y6F", "name": "Alphabet Inc. (Class A)", "yahoo": "ABEC.DE", "country": "USA", "sector": "Technologie", "type": "Aktie"},
    "ABEC.DE": {"isin": "US02079K3059", "wkn": "A14Y6F", "name": "Alphabet Inc. (Class A)", "yahoo": "ABEC.DE", "country": "USA", "sector": "Technologie", "type": "Aktie"},

    "RHM.DE": {"isin": "DE0007030009", "wkn": "703000", "name": "Rheinmetall AG", "yahoo": "RHM.DE", "country": "Deutschland", "sector": "Industrie / Rüstung", "type": "Aktie"},
    "RHM": {"isin": "DE0007030009", "wkn": "703000", "name": "Rheinmetall AG", "yahoo": "RHM.DE", "country": "Deutschland", "sector": "Industrie / Rüstung", "type": "Aktie"},
    "703000": {"isin": "DE0007030009", "wkn": "703000", "name": "Rheinmetall AG", "yahoo": "RHM.DE", "country": "Deutschland", "sector": "Industrie / Rüstung", "type": "Aktie"},
    "DE0007030009": {"isin": "DE0007030009", "wkn": "703000", "name": "Rheinmetall AG", "yahoo": "RHM.DE", "country": "Deutschland", "sector": "Industrie / Rüstung", "type": "Aktie"},

    "SAP.DE": {"isin": "DE0007164600", "wkn": "716460", "name": "SAP SE", "yahoo": "SAP.DE", "country": "Deutschland", "sector": "Technologie", "type": "Aktie"},
    "SAP": {"isin": "DE0007164600", "wkn": "716460", "name": "SAP SE", "yahoo": "SAP.DE", "country": "Deutschland", "sector": "Technologie", "type": "Aktie"},
    "716460": {"isin": "DE0007164600", "wkn": "716460", "name": "SAP SE", "yahoo": "SAP.DE", "country": "Deutschland", "sector": "Technologie", "type": "Aktie"},
    "DE0007164600": {"isin": "DE0007164600", "wkn": "716460", "name": "SAP SE", "yahoo": "SAP.DE", "country": "Deutschland", "sector": "Technologie", "type": "Aktie"},

    "PLTR": {"isin": "US69608A1088", "wkn": "A2QA4J", "name": "Palantir Technologies Inc.", "yahoo": "PTX.DE", "country": "USA", "sector": "Technologie", "type": "Aktie"},
    "A2QA4J": {"isin": "US69608A1088", "wkn": "A2QA4J", "name": "Palantir Technologies Inc.", "yahoo": "PTX.DE", "country": "USA", "sector": "Technologie", "type": "Aktie"},
    "US69608A1088": {"isin": "US69608A1088", "wkn": "A2QA4J", "name": "Palantir Technologies Inc.", "yahoo": "PTX.DE", "country": "USA", "sector": "Technologie", "type": "Aktie"},

    "ASML": {"isin": "NL0010273215", "wkn": "A1J4U4", "name": "ASML Holding N.V.", "yahoo": "ASME.DE", "country": "Europa (ex DE)", "sector": "Technologie", "type": "Aktie"},
    "A1J4U4": {"isin": "NL0010273215", "wkn": "A1J4U4", "name": "ASML Holding N.V.", "yahoo": "ASME.DE", "country": "Europa (ex DE)", "sector": "Technologie", "type": "Aktie"},
    "NL0010273215": {"isin": "NL0010273215", "wkn": "A1J4U4", "name": "ASML Holding N.V.", "yahoo": "ASME.DE", "country": "Europa (ex DE)", "sector": "Technologie", "type": "Aktie"},

    "AVGO": {"isin": "US11135F1012", "wkn": "A2JG9Z", "name": "Broadcom Inc.", "yahoo": "1YD.DE", "country": "USA", "sector": "Technologie", "type": "Aktie"},
    "A2JG9Z": {"isin": "US11135F1012", "wkn": "A2JG9Z", "name": "Broadcom Inc.", "yahoo": "1YD.DE", "country": "USA", "sector": "Technologie", "type": "Aktie"},
    "US11135F1012": {"isin": "US11135F1012", "wkn": "A2JG9Z", "name": "Broadcom Inc.", "yahoo": "1YD.DE", "country": "USA", "sector": "Technologie", "type": "Aktie"},

    "MUV2.DE": {"isin": "DE0008430026", "wkn": "843002", "name": "Münchener Rück AG", "yahoo": "MUV2.DE", "country": "Deutschland", "sector": "Finanzen", "type": "Aktie"},
    "843002": {"isin": "DE0008430026", "wkn": "843002", "name": "Münchener Rück AG", "yahoo": "MUV2.DE", "country": "Deutschland", "sector": "Finanzen", "type": "Aktie"},
    "DE0008430026": {"isin": "DE0008430026", "wkn": "843002", "name": "Münchener Rück AG", "yahoo": "MUV2.DE", "country": "Deutschland", "sector": "Finanzen", "type": "Aktie"},

    "AAPL": {"isin": "US0378331005", "wkn": "865985", "name": "Apple Inc.", "yahoo": "APC.DE", "country": "USA", "sector": "Technologie", "type": "Aktie"},
    "865985": {"isin": "US0378331005", "wkn": "865985", "name": "Apple Inc.", "yahoo": "APC.DE", "country": "USA", "sector": "Technologie", "type": "Aktie"},
    "US0378331005": {"isin": "US0378331005", "wkn": "865985", "name": "Apple Inc.", "yahoo": "APC.DE", "country": "USA", "sector": "Technologie", "type": "Aktie"},

    "MSFT": {"isin": "US5949181045", "wkn": "870747", "name": "Microsoft Corp.", "yahoo": "MSF.DE", "country": "USA", "sector": "Technologie", "type": "Aktie"},
    "870747": {"isin": "US5949181045", "wkn": "870747", "name": "Microsoft Corp.", "yahoo": "MSF.DE", "country": "USA", "sector": "Technologie", "type": "Aktie"},
    "US5949181045": {"isin": "US5949181045", "wkn": "870747", "name": "Microsoft Corp.", "yahoo": "MSF.DE", "country": "USA", "sector": "Technologie", "type": "Aktie"},

    "AMZN": {"isin": "US0231351067", "wkn": "906866", "name": "Amazon.com Inc.", "yahoo": "AMZ.DE", "country": "USA", "sector": "Konsumgüter", "type": "Aktie"},
    "906866": {"isin": "US0231351067", "wkn": "906866", "name": "Amazon.com Inc.", "yahoo": "AMZ.DE", "country": "USA", "sector": "Konsumgüter", "type": "Aktie"},
    "US0231351067": {"isin": "US0231351067", "wkn": "906866", "name": "Amazon.com Inc.", "yahoo": "AMZ.DE", "country": "USA", "sector": "Konsumgüter", "type": "Aktie"},

    "TSLA": {"isin": "US88160R1014", "wkn": "A1CX3T", "name": "Tesla Inc.", "yahoo": "TL0.DE", "country": "USA", "sector": "Konsumgüter", "type": "Aktie"},
    "A1CX3T": {"isin": "US88160R1014", "wkn": "A1CX3T", "name": "Tesla Inc.", "yahoo": "TL0.DE", "country": "USA", "sector": "Konsumgüter", "type": "Aktie"},
    "US88160R1014": {"isin": "US88160R1014", "wkn": "A1CX3T", "name": "Tesla Inc.", "yahoo": "TL0.DE", "country": "USA", "sector": "Konsumgüter", "type": "Aktie"},

    "META": {"isin": "US30303M1027", "wkn": "A1JWVX", "name": "Meta Platforms Inc.", "yahoo": "FB2A.DE", "country": "USA", "sector": "Technologie", "type": "Aktie"},
    "A1JWVX": {"isin": "US30303M1027", "wkn": "A1JWVX", "name": "Meta Platforms Inc.", "yahoo": "FB2A.DE", "country": "USA", "sector": "Technologie", "type": "Aktie"},
    "US30303M1027": {"isin": "US30303M1027", "wkn": "A1JWVX", "name": "Meta Platforms Inc.", "yahoo": "FB2A.DE", "country": "USA", "sector": "Technologie", "type": "Aktie"},

    "A1JX52": {"isin": "IE00B3RBWM25", "wkn": "A1JX52", "name": "Vanguard FTSE All-World UCITS ETF (Dist)", "yahoo": "VGWL.DE", "country": "Global", "sector": "Breit gestreut (Welt)", "type": "ETF"},
    "IE00B3RBWM25": {"isin": "IE00B3RBWM25", "wkn": "A1JX52", "name": "Vanguard FTSE All-World UCITS ETF (Dist)", "yahoo": "VGWL.DE", "country": "Global", "sector": "Breit gestreut (Welt)", "type": "ETF"},
    "A2PKXG": {"isin": "IE00BK5BQT80", "wkn": "A2PKXG", "name": "Vanguard FTSE All-World UCITS ETF (Acc)", "yahoo": "VWCE.DE", "country": "Global", "sector": "Breit gestreut (Welt)", "type": "ETF"},
    "IE00BK5BQT80": {"isin": "IE00BK5BQT80", "wkn": "A2PKXG", "name": "Vanguard FTSE All-World UCITS ETF (Acc)", "yahoo": "VWCE.DE", "country": "Global", "sector": "Breit gestreut (Welt)", "type": "ETF"},
    "A0RPWH": {"isin": "IE00B4L5Y983", "wkn": "A0RPWH", "name": "iShares Core MSCI World UCITS ETF", "yahoo": "EUNL.DE", "country": "Global", "sector": "Breit gestreut (Welt)", "type": "ETF"},
    "IE00B4L5Y983": {"isin": "IE00B4L5Y983", "wkn": "A0RPWH", "name": "iShares Core MSCI World UCITS ETF", "yahoo": "EUNL.DE", "country": "Global", "sector": "Breit gestreut (Welt)", "type": "ETF"},
}

LOOKTHROUGH_DATABASE = {
    "DE0008474503": {
        "name": "Deka-Technologie CF", "type": "Fonds", "country": "USA", "currency": "EUR", "sector": "Technologie",
        "breakdown": {
            "countries": {"USA": 84.5, "Taiwan": 6.2, "Niederlande": 4.1, "Sonstige": 5.2},
            "sectors": {"Halbleiter & KI": 48.0, "Software & Cloud": 32.5, "Hardware": 14.5, "Liquidität": 5.0},
            "currencies": {"USD": 88.0, "EUR": 8.0, "Sonstige": 4.0}
        }
    },
    "847450": {
        "name": "Deka-Technologie CF", "type": "Fonds", "country": "USA", "currency": "EUR", "sector": "Technologie",
        "breakdown": {
            "countries": {"USA": 84.5, "Taiwan": 6.2, "Niederlande": 4.1, "Sonstige": 5.2},
            "sectors": {"Halbleiter & KI": 48.0, "Software & Cloud": 32.5, "Hardware": 14.5, "Liquidität": 5.0},
            "currencies": {"USD": 88.0, "EUR": 8.0, "Sonstige": 4.0}
        }
    },
    "IE00B3RBWM25": {
        "name": "Vanguard FTSE All-World UCITS ETF (Dist)", "type": "ETF", "country": "Global", "currency": "EUR", "sector": "Breit gestreut (Welt)",
        "breakdown": {
            "countries": {"USA": 62.0, "Japan": 6.1, "UK": 3.8, "Frankreich": 2.8, "Deutschland": 2.1, "Sonstige": 23.2},
            "sectors": {"Technologie": 26.5, "Finanzen": 15.2, "Gesundheit": 11.4, "Industrie": 10.8, "Konsum": 12.1, "Sonstige": 24.0},
            "currencies": {"USD": 63.5, "EUR": 10.2, "JPY": 6.1, "GBP": 3.8, "Sonstige": 16.4}
        }
    },
    "A1JX52": {
        "name": "Vanguard FTSE All-World UCITS ETF (Dist)", "type": "ETF", "country": "Global", "currency": "EUR", "sector": "Breit gestreut (Welt)",
        "breakdown": {
            "countries": {"USA": 62.0, "Japan": 6.1, "UK": 3.8, "Frankreich": 2.8, "Deutschland": 2.1, "Sonstige": 23.2},
            "sectors": {"Technologie": 26.5, "Finanzen": 15.2, "Gesundheit": 11.4, "Industrie": 10.8, "Konsum": 12.1, "Sonstige": 24.0},
            "currencies": {"USD": 63.5, "EUR": 10.2, "JPY": 6.1, "GBP": 3.8, "Sonstige": 16.4}
        }
    }
}

# ==========================================
# GOOGLE DRIVE CLOUD-FUNKTIONEN
# ==========================================
def get_gdrive_service():
    sa_json_str = os.environ.get("GDRIVE_SERVICE_ACCOUNT_JSON", "").strip()
    if not sa_json_str:
        return None
    try:
        sa_info = json.loads(sa_json_str)
        creds = service_account.Credentials.from_service_account_info(
            sa_info,
            scopes=["https://www.googleapis.com/auth/drive"]
        )
        return build("drive", "v3", credentials=creds, cache_discovery=False)
    except Exception as e:
        logger.error("Google Drive Init-Fehler: %s", e)
        return None

def find_drive_file_id(service, folder_id: str) -> str | None:
    query = f"name = '{DRIVE_FILENAME}' and '{folder_id}' in parents and trashed = false"
    results = service.files().list(q=query, spaces="drive", fields="files(id, name)", pageSize=1).execute()
    files = results.get("files", [])
    return files[0]["id"] if files else None

def save_to_gdrive(data: dict) -> bool:
    service = get_gdrive_service()
    if not service:
        return False
    folder_id = os.environ.get("GDRIVE_FOLDER_ID", DEFAULT_GDRIVE_FOLDER_ID).strip()
    json_bytes = json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8")
    media = MediaIoBaseUpload(io.BytesIO(json_bytes), mimetype="application/json", resumable=False)

    existing_file_id = find_drive_file_id(service, folder_id)
    if existing_file_id:
        service.files().update(fileId=existing_file_id, media_body=media).execute()
    else:
        service.files().create(body={"name": DRIVE_FILENAME, "parents": [folder_id]}, media_body=media, fields="id").execute()
    return True

def load_from_gdrive() -> dict | None:
    service = get_gdrive_service()
    if not service:
        return None
    folder_id = os.environ.get("GDRIVE_FOLDER_ID", DEFAULT_GDRIVE_FOLDER_ID).strip()
    existing_file_id = find_drive_file_id(service, folder_id)
    if not existing_file_id:
        return {"holdings": [], "sparplaene": []}

    request_drive = service.files().get_media(fileId=existing_file_id)
    fh = io.BytesIO()
    downloader = MediaIoBaseDownload(fh, request_drive)
    done = False
    while not done:
        _, done = downloader.next_chunk()
    fh.seek(0)
    return json.loads(fh.read().decode("utf-8"))

# ==========================================
# OPENFIGI + TRADEGATE + YAHOO HYBRID-KURSABFRAGE
# ==========================================
def parse_german_float(val) -> float | None:
    if val is None:
        return None
    if isinstance(val, (int, float)):
        return float(val) if val > 0 else None
    s = str(val).strip().replace(".", "").replace(",", ".")
    try:
        num = float(s)
        return num if num > 0 else None
    except ValueError:
        return None

def lookup_openfigi_backend(identifier: str) -> dict:
    clean = identifier.strip().upper()
    if len(clean) == 12 and clean[:2].isalpha():
        payload = [{"idType": "ID_ISIN", "idValue": clean}]
    elif len(clean) == 6 and clean.isalnum():
        payload = [{"idType": "ID_WKN", "idValue": clean}]
    else:
        return {}

    try:
        r = requests.post(
            "https://api.openfigi.com/v3/mapping",
            json=payload,
            headers={"Content-Type": "application/json"},
            timeout=4
        )
        if not r.ok:
            return {}
        data = r.json()
        entries = data[0].get("data", []) if isinstance(data, list) and data else []
        if not entries:
            return {}

        is_eu = clean.startswith(("DE", "NL", "FR", "IT", "ES", "AT"))
        preferred = None
        if is_eu:
            preferred = next((e for e in entries if e.get("exchCode") in ("GR", "GF", "GY")), None)
        else:
            preferred = next((e for e in entries if e.get("exchCode") in ("US", "UW", "UN")), None)
        if not preferred:
            preferred = entries[0]

        ticker = (preferred.get("ticker") or "").upper().strip()
        exch = (preferred.get("exchCode") or "").upper()
        if ticker and exch in ("GR", "GF", "GY", "GD", "GM", "GS") and not ticker.endswith(".DE"):
            ticker = f"{ticker}.DE"
        elif ticker and exch == "NA" and not ticker.endswith(".AS"):
            ticker = f"{ticker}.AS"
        elif ticker and exch == "FP" and not ticker.endswith(".PA"):
            ticker = f"{ticker}.PA"

        return {
            "name": (preferred.get("name") or "").strip(),
            "ticker": ticker or None,
            "isin": clean if len(clean) == 12 else None,
            "wkn": clean if len(clean) == 6 else None
        }
    except Exception:
        return {}

def fetch_tradegate_quote(isin: str) -> dict | None:
    if not isin or len(isin) != 12:
        return None
    try:
        url = f"https://data.tradegate.de/kurse.php?isin={isin}"
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Accept": "application/json, text/javascript, */*; q=0.01",
            "Referer": "https://www.tradegate.de/"
        }
        r = requests.get(url, headers=headers, timeout=4)
        if not r.ok:
            return None
        data = r.json()
        if not isinstance(data, dict) or data.get("error"):
            return None

        last_p = parse_german_float(data.get("last"))
        bid_p = parse_german_float(data.get("bid"))
        ask_p = parse_german_float(data.get("ask"))
        close_p = parse_german_float(data.get("close"))

        price = last_p or (round((bid_p + ask_p) / 2, 2) if (bid_p and ask_p) else (bid_p or ask_p or close_p))
        if not price or price <= 0:
            return None

        chg_pct = 0.0
        delta_raw = data.get("delta")
        if delta_raw is not None:
            parsed_delta = parse_german_float(str(delta_raw).replace("%", "").replace("+", ""))
            if parsed_delta is not None:
                chg_pct = -parsed_delta if str(delta_raw).strip().startswith("-") else parsed_delta
        elif close_p and close_p > 0:
            chg_pct = ((price - close_p) / close_p) * 100.0

        return {
            "status": "success",
            "price": round(price, 2),
            "changePct": round(chg_pct, 2),
            "currency": "EUR",
            "source": "Tradegate"
        }
    except Exception as e:
        logger.debug("Tradegate-Abruf für %s nicht verfügbar: %s", isin, e)
        return None

def yahoo_search_metadata(query: str) -> dict:
    try:
        url = f"https://query2.finance.yahoo.com/v1/finance/search?q={requests.utils.quote(query)}&quotesCount=5&newsCount=0"
        r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=4)
        if r.ok:
            quotes = r.json().get("quotes", [])
            if quotes:
                de_match = next((q for q in quotes if str(q.get("symbol", "")).endswith(".DE")), None)
                best = de_match or quotes[0]
                return {
                    "symbol": best.get("symbol", query),
                    "name": best.get("longname") or best.get("shortname") or "",
                    "type": "ETF" if best.get("quoteType") == "ETF" else "Aktie"
                }
    except Exception:
        pass
    return {}

def resolve_security_info(identifier: str) -> dict:
    clean = identifier.strip().upper()
    if clean in SECURITY_MASTER_DB:
        return SECURITY_MASTER_DB[clean].copy()

    isin = clean if (len(clean) == 12 and clean[:2].isalpha()) else None
    wkn = clean if (len(clean) == 6 and clean.isalnum()) else None

    figi = lookup_openfigi_backend(clean)
    meta = yahoo_search_metadata(figi.get("ticker") or clean)

    yahoo_sym = figi.get("ticker") or meta.get("symbol") or clean
    name = figi.get("name") or meta.get("name") or clean
    sec_type = meta.get("type") or ("Fonds" if clean.startswith(("DE000", "LU")) else "Aktie")

    return {
        "isin": isin,
        "wkn": wkn,
        "name": name,
        "yahoo": yahoo_sym,
        "country": "Deutschland" if yahoo_sym.endswith(".DE") else "Global",
        "sector": "Technologie",
        "type": sec_type
    }

def fetch_single_quote(identifier: str):
    orig_id = identifier.strip().upper()
    sec = resolve_security_info(orig_id)

    if sec.get("isin"):
        tg_res = fetch_tradegate_quote(sec["isin"])
        if tg_res and tg_res.get("status") == "success":
            tg_res["name"] = sec.get("name") or orig_id
            tg_res["symbol"] = sec.get("yahoo") or orig_id
            return orig_id, tg_res

    yahoo_sym = sec.get("yahoo") or orig_id
    try:
        ticker = yf.Ticker(yahoo_sym)
        hist = ticker.history(period="2d")
        if hist.empty:
            info = ticker.fast_info
            price = getattr(info, "last_price", None) or getattr(info, "regular_market_price", None)
            prev = getattr(info, "previous_close", None) or price
            cur = getattr(info, "currency", "EUR" if yahoo_sym.endswith(".DE") else "USD")
            chg = (((price - prev) / prev) * 100) if prev and price else 0.0
            if price:
                return orig_id, {
                    "status": "success",
                    "price": round(float(price), 2),
                    "changePct": round(float(chg), 2),
                    "currency": cur,
                    "name": sec.get("name") or orig_id,
                    "symbol": yahoo_sym,
                    "source": "Yahoo"
                }
            return orig_id, {"status": "not_found"}

        current_price = float(hist["Close"].iloc[-1])
        prev_close = float(hist["Close"].iloc[-2]) if len(hist) > 1 else current_price
        chg_pct = ((current_price - prev_close) / prev_close) * 100 if prev_close > 0 else 0.0
        cur = "EUR" if yahoo_sym.endswith(".DE") else "USD"
        try:
            cur = ticker.fast_info.currency or cur
        except Exception:
            pass

        return orig_id, {
            "status": "success",
            "price": round(current_price, 2),
            "changePct": round(chg_pct, 2),
            "currency": cur,
            "name": sec.get("name") or orig_id,
            "symbol": yahoo_sym,
            "source": "Yahoo"
        }
    except Exception as ex:
        logger.warning("Quote-Fehler für %s (%s): %s", orig_id, yahoo_sym, ex)
        return orig_id, {"status": "error", "message": str(ex)}

# ==========================================
# HISTORIE-CACHE & TWELVE DATA HELFER
# ==========================================
def _history_cache_get(key: str) -> dict | None:
    entry = _HISTORY_CACHE.get(key)
    if not entry:
        return None
    ts, payload = entry
    if (time.time() - ts) > HISTORY_CACHE_TTL_SEC:
        _HISTORY_CACHE.pop(key, None)
        return None
    return payload

def _history_cache_set(key: str, payload: dict) -> None:
    if len(_HISTORY_CACHE) > 500:
        oldest = next(iter(_HISTORY_CACHE))
        _HISTORY_CACHE.pop(oldest, None)
    _HISTORY_CACHE[key] = (time.time(), payload)

def _fetch_twelvedata_closes(sym: str, safe_range: str) -> tuple[list[float], str, str] | None:
    if not TWELVEDATA_API_KEY:
        return None

    range_to_size = {
        "1mo": 30,
        "3mo": 90,
        "6mo": 140,
        "1y": 260,
        "2y": 520,
        "5y": 1300,
    }
    outputsize = range_to_size.get(safe_range, 260)

    td_symbol = sym
    exchange_param = ""
    if sym.endswith(".DE"):
        td_symbol = sym[:-3]
        exchange_param = "&exchange=XETR"

    url = (
        f"https://api.twelvedata.com/time_series"
        f"?symbol={urllib.parse.quote(td_symbol)}{exchange_param}"
        f"&interval=1day&outputsize={outputsize}"
        f"&apikey={urllib.parse.quote(TWELVEDATA_API_KEY)}"
    )

    resp = requests.get(url, headers={"User-Agent": "MarketDeskProxy/1.0"}, timeout=12)
    if not resp.ok:
        logger.warning("TwelveData HTTP %s für %s", resp.status_code, td_symbol)
        return None
    data = resp.json()
    if data.get("status") != "ok" or not isinstance(data.get("values"), list):
        logger.warning(
            "TwelveData kein Treffer für %s (exchange=%s): code=%s message=%s",
            td_symbol,
            exchange_param or "default",
            data.get("code"),
            data.get("message"),
        )
        return None

    closes: list[float] = []
    for row in reversed(data["values"]):
        try:
            val = float(row["close"])
            if val > 0:
                closes.append(round(val, 4))
        except (KeyError, TypeError, ValueError):
            continue

    if len(closes) < 30:
        return None

    meta = data.get("meta") or {}
    cur = str(meta.get("currency") or ("EUR" if sym.endswith(".DE") else "USD")).upper()
    name = str(meta.get("name") or sym)
    return closes, cur, name

# ==========================================
# GEMINI KI-BEWERTUNG (BOTTOM-UP / EUR-SICHT)
# ==========================================
def _extract_json_object(raw_text: str) -> dict | None:
    if not raw_text:
        return None
    cleaned = raw_text.strip()
    if cleaned.startswith("```"):
        cleaned = cleaned.strip("`")
        if cleaned.lower().startswith("json"):
            cleaned = cleaned[4:].strip()
    start = cleaned.find("{")
    end = cleaned.rfind("}")
    if start == -1 or end == -1 or end <= start:
        return None
    try:
        parsed = json.loads(cleaned[start:end + 1])
        return parsed if isinstance(parsed, dict) else None
    except Exception:
        return None

def call_gemini_api_server(prompt_text: str, eur_context: dict | None = None) -> tuple[dict | None, int, str]:
    api_key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not api_key or any(c.isspace() for c in api_key):
        return None, 503, "GEMINI_API_KEY ist auf dem Render-Server leer oder enthält Leerzeichen."

    models_to_try = ["gemini-3.5-flash-lite", "gemini-2.5-flash-lite", "gemini-2.5-flash"]
    last_status = 502
    last_detail = "Gemini API lieferte keine gültige Antwort."

    system_instruction = (
        "Du bist ein strenger Aktienanalyst und Investment-Committee-Referent aus Sicht eines EUR-Anlegers. "
        "Vermeide Floskeln, Marketing-Sprache und Wiederholungen zwischen den Abschnitten. "
        "Arbeite strikt faktenbasiert: Nenne konkrete Zahlen, Bewertungs-/Bilanz-Annahmen, Margen- und FX-Logik. "
        "Kennzeichne fehlende oder nicht belegte Kennzahlen zwingend als 'nicht belegt' statt zu raten. "
        "Antworte AUSSCHLIESSLICH als valides JSON mit exakt diesen Schlüsseln: "
        "aiScore (Zahl 0-10), aiVerdict (kurzes Fazit), aiConfidence (Zahl 0-10 oder 'niedrig'/'mittel'/'hoch'), "
        "whySummary (3-5 Sätze Kernthese inklusive Haupt-Chance und Haupt-Risiko), "
        "bottomUp: {"
        "company (3-5 Sätze: Geschäftsmodell, Umsatz-/FCF-Qualität, Verschuldung/Bilanz, Dividenden-/Ausschüttungsdeckung, 'nicht belegt'-Lücken), "
        "industry (3-5 Sätze: Burggraben-Mechanismus, Preissetzungsmacht, stärkstes Gegenargument / Erosionsrisiko), "
        "sector (3-5 Sätze: Wertschöpfungskette, Margentreiber, Capex-Intensität, Engpässe), "
        "region (3-5 Sätze: Rechtsraum, Regulierung, Quellensteuer/Steuerreibung, politische Risiken), "
        "macroEur (3-5 Sätze: USD/EUR- bzw. FX-Sensitivität, Zinsumfeld, Hedging-Abwägung vs. Kosten), "
        "summary (3-5 Sätze: Base/Bull-Einordnung, Tranchen-/Einstiegslogik, konkretes Abbruchkriterium / Kill-Switch)"
        "}, "
        "bullCase (2-3 Sätze), bearCase (2-3 Sätze), killCriteria (1-2 Sätze)."
    )

    ctx_line = json.dumps(eur_context or {}, ensure_ascii=False)
    full_prompt = (
        f"{system_instruction}\n"
        f"Kontext (EUR & Rohdaten): {ctx_line}\n"
        f"Aufgabe: {prompt_text}\n"
        f"Anforderung an Tiefe: Jeder bottomUp-Wert muss eigenständig sein und darf NICHT wortgleich whySummary wiederholen."
    )

    for model_name in models_to_try:
        try:
            url = f"[https://generativelanguage.googleapis.com/v1beta/models/](https://generativelanguage.googleapis.com/v1beta/models/){model_name}:generateContent"
            payload = {
                "contents": [{"parts": [{"text": full_prompt}]}],
                "generationConfig": {
                    "temperature": 0.25,
                    "maxOutputTokens": 2800,
                    "responseMimeType": "application/json",
                },
            }
            r = requests.post(
                url,
                params={"key": api_key},
                json=payload,
                timeout=35,
            )

            last_status = r.status_code
            if not r.ok:
                last_detail = f"Gemini HTTP {r.status_code} ({model_name}): {r.text[:200]}"
                logger.warning(last_detail)
                continue

            data = r.json()
            candidates = data.get("candidates", [])
            if not candidates:
                last_detail = f"Keine Candidates von {model_name}."
                continue

            parts = candidates[0].get("content", {}).get("parts", [])
            text_out = "\n".join(p.get("text", "") for p in parts if p.get("text")).strip()
            if not text_out:
                last_detail = f"Leere Antwort von {model_name}."
                continue

            parsed = _extract_json_object(text_out)
            bottom_up = parsed.get("bottomUp") if isinstance(parsed, dict) else None
            if not isinstance(bottom_up, dict):
                bottom_up = {
                    "company": text_out[:500],
                    "industry": "Nicht separat strukturiert – Rohantwort prüfen.",
                    "sector": "Nicht separat strukturiert – Rohantwort prüfen.",
                    "region": "Nicht separat strukturiert – Rohantwort prüfen.",
                    "macroEur": "EUR/USD- und Quellensteuer-Einfluss aus Rohantwort prüfen.",
                    "summary": (parsed or {}).get("whySummary") or text_out[:400],
                }

            return {
                "model": model_name,
                "text": text_out,
                "aiScore": (parsed or {}).get("aiScore"),
                "aiVerdict": (parsed or {}).get("aiVerdict"),
                "aiConfidence": (parsed or {}).get("aiConfidence"),
                "whySummary": (parsed or {}).get("whySummary"),
                "bullCase": (parsed or {}).get("bullCase"),
                "bearCase": (parsed or {}).get("bearCase"),
                "killCriteria": (parsed or {}).get("killCriteria"),
                "bottomUp": bottom_up,
            }, 200, "ok"
        except requests.Timeout:
            last_status = 504
            last_detail = f"Timeout bei {model_name}."
            logger.warning(last_detail)
        except Exception as e:
            last_status = 502
            last_detail = f"Fehler bei {model_name}: {e}"
            logger.warning(last_detail)

    return None, last_status, last_detail

# ==========================================
# API ENDPUNKTE
# ==========================================
@app.get("/")
def health_check():
    gdrive_configured = bool(os.environ.get("GDRIVE_SERVICE_ACCOUNT_JSON", "").strip())
    gemini_configured = bool(os.environ.get("GEMINI_API_KEY", "").strip())
    twelvedata_configured = bool(TWELVEDATA_API_KEY)
    return {
        "status": "online",
        "service": "Market Desk Proxy & Cloud Engine",
        "version": "3.8.3-TwelveData-Tradegate-GDrive-Gemini-BottomUp",
        "gdrive_connected": gdrive_configured,
        "gemini_connected": gemini_configured,
        "twelvedata_connected": twelvedata_configured
    }

@app.post("/gemini-analyze")
async def gemini_analyze(request: Request):
    """Führt im Hintergrund die strukturierte Bottom-up-Aktienbewertung (EUR-Sicht) aus."""
    api_key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not api_key:
        raise HTTPException(
            status_code=503,
            detail="GEMINI_API_KEY ist auf dem Render-Server noch nicht hinterlegt."
        )

    payload = await request.json()
    ticker = str(payload.get("ticker", "")).strip()
    name = str(payload.get("name", ticker)).strip()
    prompt_text = str(payload.get("prompt", "")).strip()
    if not prompt_text:
        prompt_text = (
            f"Bottom-up-Analyse für {name} ({ticker}) aus EUR-Anleger-Sicht: "
            "1. Unternehmen & Zahlen, 2. Branche & Burggraben, 3. Sektor & Wertschöpfung, "
            "4. Region & Regulierung, 5. Makro & EUR-FX, 6. Abschluss-Synthese."
        )

    eur_context = {
        "ticker": ticker,
        "name": name,
        "isin": payload.get("isin"),
        "currency": payload.get("currency"),
        "priceEur": payload.get("priceEur"),
        "sector": payload.get("sector"),
    }

    res, status_code, detail = call_gemini_api_server(prompt_text, eur_context=eur_context)
    if not res:
        http_status = 429 if status_code == 429 else (504 if status_code == 504 else 502)
        raise HTTPException(status_code=http_status, detail=detail)

    return {
        "status": "success",
        "model": res["model"],
        "text": res["text"],
        "aiScore": res["aiScore"],
        "aiVerdict": res["aiVerdict"],
        "aiConfidence": res["aiConfidence"],
        "whySummary": res["whySummary"],
        "bullCase": res["bullCase"],
        "bearCase": res["bearCase"],
        "killCriteria": res["killCriteria"],
        "bottomUp": res["bottomUp"],
    }

@app.post("/save-portfolio")
async def save_portfolio(request: Request):
    try:
        data = await request.json()
        with open(PORTFOLIO_FILE, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        gdrive_ok = save_to_gdrive(data)
        logger.info("Depot gespeichert (%d Positionen, Google Drive: %s).", len(data.get("holdings", [])), gdrive_ok)
        return {
            "status": "success",
            "storage": "google_drive" if gdrive_ok else "local_fallback"
        }
    except Exception as e:
        logger.error("Fehler beim Speichern des Depots: %s", e)
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/load-portfolio")
def load_portfolio():
    try:
        drive_data = load_from_gdrive()
        if drive_data is not None:
            with open(PORTFOLIO_FILE, "w", encoding="utf-8") as f:
                json.dump(drive_data, f, ensure_ascii=False, indent=2)
            return drive_data

        if os.path.exists(PORTFOLIO_FILE):
            with open(PORTFOLIO_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        return {"holdings": [], "sparplaene": []}
    except Exception as e:
        logger.error("Fehler beim Laden des Depots: %s", e)
        raise HTTPException(status_code=500, detail=str(e))

@app.post("/batch-quotes")
async def batch_quotes(request: Request):
    payload = await request.json()
    identifiers = payload.get("identifiers", [])
    if not identifiers:
        raise HTTPException(status_code=400, detail="Keine Identifiers angegeben")

    results = {}
    with ThreadPoolExecutor(max_workers=8) as executor:
        futures = [executor.submit(fetch_single_quote, ident) for ident in identifiers]
        for f in futures:
            ident, res = f.result()
            results[ident] = res

    return {"status": "ok", "count": len(results), "data": results}

@app.get("/quote-deep")
def quote_deep(query: str = ""):
    clean = query.strip().upper()
    if not clean:
        raise HTTPException(status_code=400, detail="Keine Query angegeben")

    if clean in LOOKTHROUGH_DATABASE:
        base = LOOKTHROUGH_DATABASE[clean]
        _, quote_res = fetch_single_quote(clean)
        price = quote_res.get("price") if quote_res.get("status") == "success" else None
        return {
            "status": "success",
            "ticker": clean,
            "isin": clean if len(clean) == 12 else None,
            "wkn": clean if len(clean) == 6 else None,
            "name": base["name"],
            "type": base["type"],
            "country": base["country"],
            "currency": base["currency"],
            "sector": base["sector"],
            "price": price,
            "breakdown": base.get("breakdown")
        }

    sec = resolve_security_info(clean)
    _, quote_res = fetch_single_quote(clean)

    yahoo_sym = sec.get("yahoo") or clean
    name = sec.get("name") or clean
    cur = quote_res.get("currency") or "EUR"
    price = quote_res.get("price") if quote_res.get("status") == "success" else None
    change_pct = quote_res.get("changePct") if quote_res.get("status") == "success" else None
    country = sec.get("country", "Global")
    sector = sec.get("sector", "Technologie")
    sec_type = sec.get("type", "Aktie")

    extra_metrics = {}
    try:
        t = yf.Ticker(yahoo_sym)
        info = t.info or {}
        if name == clean or len(name) <= 6:
            name = info.get("longName") or info.get("shortName") or name
        c_raw = info.get("country")
        if c_raw in ["United States", "US"]:
            country = "USA"
        elif c_raw == "Germany":
            country = "Deutschland"
        if info.get("sector"):
            sector = info.get("sector")
        extra_metrics = {
            "peRatio": info.get("forwardPE") or info.get("trailingPE"),
            "dividendYield": info.get("dividendYield"),
            "fiftyTwoWeekHigh": info.get("fiftyTwoWeekHigh"),
            "fiftyTwoWeekLow": info.get("fiftyTwoWeekLow"),
            "targetMeanPrice": info.get("targetMeanPrice"),
            "revenueGrowth": info.get("revenueGrowth"),
            "profitMargins": info.get("profitMargins"),
        }
    except Exception:
        pass

    return {
        "status": "success",
        "ticker": yahoo_sym,
        "isin": sec.get("isin"),
        "wkn": sec.get("wkn"),
        "name": name,
        "type": sec_type,
        "country": country,
        "currency": cur,
        "sector": sector,
        "price": round(float(price), 2) if price else None,
        "changePct": change_pct,
        "source": quote_res.get("source", "Hybrid"),
        **extra_metrics
    }

@app.get("/history")
def get_history(query: str = "", range: str = "1y", interval: str = "1d"):
    clean = query.strip().upper()
    if not clean:
        raise HTTPException(status_code=400, detail="Keine Query angegeben")

    valid_ranges = {"1mo", "3mo", "6mo", "1y", "2y", "5y"}
    valid_intervals = {"1d", "1wk"}
    safe_range = range if range in valid_ranges else "1y"
    safe_interval = interval if interval in valid_intervals else "1d"

    cache_key = f"{clean}:{safe_range}:{safe_interval}"
    cached = _history_cache_get(cache_key)
    if cached:
        return {**cached, "cached": True}

    sec = resolve_security_info(clean)
    db_keys = [
        k for k, v in SECURITY_MASTER_DB.items()
        if sec.get("isin") and v.get("isin") == sec.get("isin")
        and len(k) <= 6 and k.isalpha()
    ]

    td_candidates: list[str] = []
    for cand in db_keys + [
        sec.get("yahoo"),
        clean if not (len(clean) == 12 and clean[:2].isalpha()) else None,
        sec.get("yahoo").split(".")[0] if sec.get("yahoo") and "." in sec.get("yahoo") else None,
    ]:
        if cand and cand.upper() not in td_candidates:
            td_candidates.append(cand.upper())

    yf_candidates: list[str] = []
    for cand in [
        sec.get("yahoo"),
        clean if not (len(clean) == 12 and clean[:2].isalpha()) else None,
        sec.get("yahoo").split(".")[0] if sec.get("yahoo") and "." in sec.get("yahoo") else None,
    ] + db_keys:
        if cand and cand.upper() not in yf_candidates:
            yf_candidates.append(cand.upper())

    if safe_interval == "1d" and TWELVEDATA_API_KEY:
        for sym in td_candidates:
            try:
                td = _fetch_twelvedata_closes(sym, safe_range)
                if td:
                    closes, cur, td_name = td
                    payload = {
                        "ok": True,
                        "query": clean,
                        "symbol": sym,
                        "name": sec.get("name") or td_name or sym,
                        "isin": sec.get("isin"),
                        "wkn": sec.get("wkn"),
                        "currency": cur,
                        "closes": closes,
                        "source": "twelvedata",
                    }
                    _history_cache_set(cache_key, payload)
                    return payload
            except Exception as ex:
                logger.warning("TwelveData History-Fehler für %s (%s): %s", clean, sym, ex)

    for sym in yf_candidates:
        try:
            t = yf.Ticker(sym)
            hist = t.history(period=safe_range, interval=safe_interval)
            if hist is None or hist.empty or "Close" not in hist:
                continue

            closes = [round(float(x), 4) for x in hist["Close"].dropna().tolist() if float(x) > 0]
            if len(closes) < 30:
                continue

            cur = "EUR" if sym.endswith(".DE") else "USD"
            raw_cur = ""
            try:
                fast_cur = getattr(t.fast_info, "currency", None)
                if fast_cur:
                    raw_cur = str(fast_cur)
                    cur = raw_cur.upper()
            except Exception:
                pass

            if raw_cur == "GBp":
                closes = [round(c / 100.0, 4) for c in closes]
                cur = "GBP"

            payload = {
                "ok": True,
                "query": clean,
                "symbol": sym,
                "name": sec.get("name") or sym,
                "isin": sec.get("isin"),
                "wkn": sec.get("wkn"),
                "currency": cur,
                "closes": closes,
                "source": "yfinance-proxy",
            }
            _history_cache_set(cache_key, payload)
            return payload
        except Exception as ex:
            logger.warning("History-Fehler für %s (%s): %s", clean, sym, ex)

    fallback_sym = yf_candidates[0] if yf_candidates else clean
    return {
        "ok": False,
        "query": clean,
        "symbol": fallback_sym,
        "name": sec.get("name") or clean,
        "isin": sec.get("isin"),
        "wkn": sec.get("wkn"),
        "currency": "EUR" if fallback_sym.endswith(".DE") else "USD",
        "closes": [],
        "source": "history-fallback",
    }
