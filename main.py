import base64
import html
import logging
import os
import quopri
import re
import json
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from typing import Optional
from fastapi import FastAPI, HTTPException, Query
from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import InstalledAppFlow
from googleapiclient.discovery import build

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("UPITrackerBackend")

app = FastAPI()


SCOPES = ['https://www.googleapis.com/auth/gmail.readonly']

# Thread-local storage to safely isolate Google API client instances per thread
thread_local = threading.local()
BANK_PATTERNS = [
    # 1. HDFC UPI Debit
    {
        "bank": "HDFC",
        "pattern": r"(?:Rs\.?|INR)\s*(?P<amount>[\d,]+(?:\.\d+)?)\s*is\s*(?P<type>debited)\b.*?(?:account|A/C)\s*(?:ending\s*)?(?:in\s*)?\(?\*?(?P<account>\d{4})\)?\s*towards\s*VPA\s*(?P<merchant>[^\n\r,]+?)(?:\s*\(|\s*on\s+\d|\.|$)"
    },
    # 2. HDFC Credit Card Debit
    {
        "bank": "HDFC",
        "pattern": r"(?:Rs\.?|INR)\s*(?P<amount>[\d,]+(?:\.\d+)?)\s*has\s*been\s*(?P<type>debited)\b.*?(?:HDFC|Card|account|A/C)\s*(?:ending\s*)?\(?\*?(?P<account>\d{4})\)?\s*towards\s*(?P<merchant>[^\n\r,]+?)(?:\s+on\s+|\.|$)"
    },
    # 3. ICICI Credit Card Debit
    {
        "bank": "ICICI",
        "pattern": r"(?:ICICI|Credit Card|A/C|account)\s*(?:ending\s*)?(?:XX|\*)*(?P<account>\d{4})\s*has\s*been\s*used\s*for\s*a\s*transaction\s*of\s*(?:INR|Rs\.?)\s*(?P<amount>[\d,]+(?:\.\d+)?).*?Info:\s*(?P<merchant>[^\n\r,.]+)"
    },
    # 4. IDFC FIRST Bank Credit Card Debit (Explicit IDFC check)
    {
        "bank": "IDFC",
        "pattern": r"(?:INR|Rs\.?)\s*(?P<amount>[\d,]+(?:\.\d+)?)\s*(?P<type>spent|debited)\b.*?IDFC.*?(?:Card|account|A/C)\s*(?:ending\s*)?(?:XX|\*)*(?P<account>\d{4})\s*at\s*(?P<merchant>[^\n\r,]+?)(?:\s+on\s+|\.|$)"
    },
    # 5. SBI Credit Card Debit (Explicit SBI check)
    {
        "bank": "SBI",
        "pattern": r"(?:Rs\.?|INR)\s*(?P<amount>[\d,]+(?:\.\d+)?)\s*(?P<type>spent|debited)\b.*?SBI.*?(?:Card|account|A/C)\s*(?:ending\s*)?(?:XX|\*)*(?P<account>\d{4})\s*at\s*(?P<merchant>[^\n\r.]+?)(?:\s+on\s+\d{2}/\d{2}/\d{2}|\s+on\s+|\.|$)"
    }
]

def get_creds():
    creds = None
    
    # 1. Try reading token from Environment Variable first, then local file
    token_json_str = os.environ.get("GOOGLE_TOKEN_JSON")
    if token_json_str:
        token_info = json.loads(token_json_str)
        creds = Credentials.from_authorized_user_info(token_info, SCOPES)
    elif os.path.exists('token.json'):
        creds = Credentials.from_authorized_user_file('token.json', SCOPES)
        
    # 2. If token is missing or expired, refresh or re-authenticate
    if not creds or not creds.valid:
        if creds and creds.expired and creds.refresh_token:
            creds.refresh(Request())
        else:
            creds_json_str = os.environ.get("GOOGLE_CREDENTIALS_JSON")
            if creds_json_str:
                client_config = json.loads(creds_json_str)
                flow = InstalledAppFlow.from_client_config(client_config, SCOPES)
            else:
                flow = InstalledAppFlow.from_client_secrets_file('credentials.json', SCOPES)
            creds = flow.run_local_server(port=0)
            
    return creds

def get_thread_safe_gmail_service():
    """Generates a unique, thread-isolated Gmail API client instance."""
    if not hasattr(thread_local, "service"):
        creds = get_creds()
        thread_local.service = build('gmail', 'v1', credentials=creds)
    return thread_local.service

def extract_mime_parts(payload):
    text_parts = []
    if 'parts' in payload:
        for part in payload['parts']:
            text_parts.extend(extract_mime_parts(part))
    else:
        mime_type = payload.get('mimeType', '')
        body_data = payload.get('body', {}).get('data', '')
        if body_data and mime_type in ['text/plain', 'text/html']:
            text_parts.append((mime_type, body_data))
    return text_parts

def clean_html(text):
    unescaped = html.unescape(text)
    clean = re.sub(r'<[^>]+>', ' ', unescaped)
    return " ".join(clean.split())

def get_email_body(msg_data):
    try:
        payload = msg_data.get('payload', {})
        extracted = extract_mime_parts(payload)
        
        raw_bytes = b""
        plain_parts = [data for mtype, data in extracted if mtype == 'text/plain']
        if plain_parts:
            raw_bytes = base64.urlsafe_b64decode(plain_parts[0])
        elif extracted:
            raw_bytes = base64.urlsafe_b64decode(extracted[0][1])
        else:
            return msg_data.get('snippet', '')

        decoded_bytes = quopri.decodestring(raw_bytes)
        text = decoded_bytes.decode('utf-8', errors='ignore')
        return clean_html(text)
    except Exception as e:
        logger.error(f"Error decoding email body: {e}")
        return msg_data.get('snippet', '')

def get_email_date(msg_data):
    try:
        internal_date_ms = int(msg_data.get('internalDate', 0))
        if internal_date_ms > 0:
            dt = datetime.fromtimestamp(internal_date_ms / 1000.0, tz=timezone.utc)
            return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    except Exception as e:
        logger.error(f"Error parsing date: {e}")
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

def parse_text(text):
    clean_text = clean_html(text)
    for entry in BANK_PATTERNS:
        match = re.search(entry["pattern"], clean_text, re.IGNORECASE)
        if match:
            data = match.groupdict()
            return {
                "bank": entry["bank"],
                "type": "debit",
                "amount": float(data["amount"].replace(",", "")),
                "account_number": str(data["account"]),
                "merchant": str(data["merchant"]).strip()
            }
    return None

def fetch_single_message(msg_id, bank_filter=None):
    try:
        service = get_thread_safe_gmail_service()
        response = service.users().messages().get(userId='me', id=msg_id, format='full').execute()
        email_text = get_email_body(response)
        email_date = get_email_date(response)
        
        parsed = parse_text(email_text)
        if parsed:
            if bank_filter and parsed["bank"].upper() != bank_filter.upper():
                return None
            
            parsed["email_id"] = msg_id
            parsed["date"] = email_date
            return parsed
    except Exception as e:
        logger.error(f"Error fetching msg {msg_id}: {e}")
    return None

def validate_and_parse_date(date_str: str, param_name: str) -> datetime:
    try:
        dt = datetime.strptime(date_str, "%Y-%m-%d")
        return dt.replace(tzinfo=timezone(timedelta(hours=5, minutes=30)))
    except ValueError:
        raise HTTPException(status_code=400, detail=f"Invalid format for '{param_name}'. Use YYYY-MM-DD.")

@app.get("/fetch-transactions")
def fetch_transactions(
    start_date: Optional[str] = Query(None),
    end_date: Optional[str] = Query(None),
    bank: Optional[str] = Query(None)
):
    logger.info("==================================================")
    logger.info(f"📥 Incoming Request: start_date={start_date}, end_date={end_date}, bank={bank}")

    if start_date and end_date:
        start_dt = validate_and_parse_date(start_date, "start_date").replace(hour=0, minute=0, second=0)
        end_dt = validate_and_parse_date(end_date, "end_date").replace(hour=23, minute=59, second=59)
    else:
        today = datetime.now(timezone(timedelta(hours=5, minutes=30)))
        start_dt = today.replace(day=24, hour=0, minute=0, second=0)
        end_dt = (today + timedelta(days=30)).replace(day=23, hour=23, minute=59, second=59)

    start_timestamp = int(start_dt.timestamp())
    end_timestamp = int(end_dt.timestamp())

    # Note: '-offer' removed to allow SBI emails containing 'exclusive offer' promo text
    query_terms = (
        "(from:hdfcbank.com OR from:idfcfirstbank.com OR from:icicibank.com OR from:sbicard.com OR HDFC OR IDFC OR ICICI OR SBI OR sbicard) "
        "(debited OR spent OR used) -credited -statement -loan -SmartEMI"
    )
    query = f"{query_terms} after:{start_timestamp} before:{end_timestamp}"

    logger.info(f"🔍 Gmail Query: '{query}'")

    main_service = build('gmail', 'v1', credentials=get_creds())
    
    messages = []
    next_page_token = None
    for _ in range(5):
        results = main_service.users().messages().list(
            userId='me', q=query, maxResults=100, pageToken=next_page_token
        ).execute()
        
        batch_msgs = results.get('messages', [])
        messages.extend(batch_msgs)
        
        next_page_token = results.get('nextPageToken')
        if not next_page_token:
            break

    logger.info(f"📊 Total Raw Messages Found: {len(messages)}")

    if not messages:
        return {"status": "success", "transactions": []}

    parsed_transactions = []
    seen_ids = set()

    msg_ids = [m['id'] for m in messages if 'id' in m]
    
    with ThreadPoolExecutor(max_workers=10) as executor:
        futures = [
            executor.submit(fetch_single_message, m_id, bank) 
            for m_id in msg_ids
        ]
        
        for future in as_completed(futures):
            res = future.result()
            if res and res['email_id'] not in seen_ids:
                seen_ids.add(res['email_id'])
                parsed_transactions.append(res)

    logger.info(f"🎉 Fully & Consistently Parsed {len(parsed_transactions)} Transactions")
    logger.info("==================================================")
    return {"status": "success", "transactions": parsed_transactions}