# main.py
import json
import logging
import uuid
from enum import Enum
from dataclasses import dataclass, field
from typing import Optional, List, Dict, Any
import os
import yaml
from dotenv import load_dotenv
from datetime import datetime, timezone
import urllib.parse
from pymongo import MongoClient
import asyncio
from livekit.agents import JobContext, WorkerOptions, cli
from livekit.agents.llm import function_tool
from livekit.agents.voice import Agent, AgentSession, RunContext
from livekit.plugins import google, silero
from livekit.plugins.deepgram import STT
from flask import Flask, jsonify, request, make_response
from flask_cors import CORS 
from livekit import api
from livekit import rtc
from route import make_outbound_call

# ----------------- Load YAML Prompt -----------------
with open("prompt.yaml", encoding="utf-8") as fh:
    loaded_data = yaml.safe_load(fh)
    SYSTEM_PROMPT: str = loaded_data.get("prompt")
    SYSTEM_GUARDRAILS : str = loaded_data.get("guardrails", "")

# ----------------- Logging & Environment -----------------
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("twilio")

load_dotenv()
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = "accounts_key.json"

LIVEKIT_API_KEY = os.getenv("LIVEKIT_API_KEY")
LIVEKIT_API_SECRET = os.getenv("LIVEKIT_API_SECRET")
DEEPGRAM_API_KEY = os.getenv("DEEPGRAM_API_KEY")

if not LIVEKIT_API_KEY or not LIVEKIT_API_SECRET:
    raise RuntimeError("LIVEKIT_API_KEY and LIVEKIT_API_SECRET must be set as environment variables.")

if not DEEPGRAM_API_KEY:
    raise RuntimeError("DEEPGRAM_API_KEY must be set as an environment variable.")

# ---------------- MongoDB (env-driven) ----------------
MONGO_USER = os.getenv("MONGO_USER", "admin")
MONGO_PASS = os.getenv("MONGO_PASS", "AcmeaiPharma@123")
MONGO_HOST = os.getenv("MONGO_HOST", "203.0.113.10")
MONGO_PORT = int(os.getenv("MONGO_PORT", "27017"))
MONGO_DB = os.getenv("MONGO_DB", "acmevoice_db")
MONGO_AUTHDB = os.getenv("MONGO_AUTHDB", "admin")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "twilio_ivr_session")

_u = urllib.parse.quote_plus(MONGO_USER)
_p = urllib.parse.quote_plus(MONGO_PASS)
MONGO_URI = f"mongodb://{_u}:{_p}@{MONGO_HOST}:{MONGO_PORT}/{MONGO_DB}?authSource={MONGO_AUTHDB}"

def _utcnow() -> datetime:
    """Timezone-aware UTC now (preferred over deprecated utcnow)."""
    return datetime.now(timezone.utc)

def _utc_iso(dt: Optional[datetime] = None) -> str:
    """ISO-8601 string with Z suffix (UTC)."""
    dt = dt or _utcnow()
    return dt.isoformat(timespec="seconds").replace("+00:00", "Z")

def _hms(total_seconds: int) -> str:
    """Format seconds to HH:MM:SS (hours can exceed 24)."""
    h, rem = divmod(total_seconds, 3600)
    m, s = divmod(rem, 60)
    return f"{h:02d}:{m:02d}:{s:02d}"

def _build_transcript_from_history(session: AgentSession["UserData"]) -> List[Dict[str, Any]]:
    """Export full user/assistant turns from LiveKit history."""
    hist = session.history.to_dict()
    items = hist.get("items", [])
    transcript = []
    turn = 1
    for it in items:
        role = it.get("role")
        content = it.get("content")
        if role in ("user", "assistant") and content:
            transcript.append({
                "id": it.get("id"),
                "role": role,
                "text": content,
                "turn": turn,
            })
            turn += 1
    return transcript

def save_session_to_mongo(session: AgentSession["UserData"], room_name: str) -> Optional[str]:
    """Persist transcripts + SIP attributes including duration."""
    try:
        with MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000) as client:
            db = client[MONGO_DB]
            collection = db[MONGO_COLLECTION]

            started_dt = session.userdata.started_at_dt or _utcnow()
            ended_dt = _utcnow()
            duration_seconds = int((ended_dt - started_dt).total_seconds())

            doc = {
                "session_id": str(uuid.uuid4()),
                "room": {"name": room_name},
                "agent_identity": os.getenv("AGENT_IDENTITY"),
                "language_preference": session.userdata.language_preference.value,
                "sip": {
                    "attributes": session.userdata.sip_attrs or {},
                    "status": (session.userdata.sip_attrs or {}).get("sip.callStatus"),
                    "phoneNumber": (session.userdata.sip_attrs or {}).get("sip.phoneNumber"),
                    "callID": (session.userdata.sip_attrs or {}).get("sip.callID"),
                    "trunkID": (session.userdata.sip_attrs or {}).get("sip.trunkID"),
                    "trunkPhoneNumber": (session.userdata.sip_attrs or {}).get("sip.trunkPhoneNumber"),
                    "ruleID": (session.userdata.sip_attrs or {}).get("sip.ruleID"),
                },
                "transcript": _build_transcript_from_history(session),
                "started_at": _utc_iso(started_dt),
                "ended_at": _utc_iso(ended_dt),
                "duration": {
                    "seconds": duration_seconds,
                    "hms": _hms(duration_seconds),
                },
            }

            res = collection.insert_one(doc)
            logger.info(f"[Mongo] Insert OK, _id={res.inserted_id}")
            return str(res.inserted_id)
    except Exception as e:
        logger.error(f"[Mongo] Failed to save session: {e}")
        return None

# ---------------- Flask app for token generation ----------------
flask_app = Flask(__name__)
CORS(flask_app, resources={r"*": {"origins": "*"}})

@flask_app.route('/getToken', methods=['GET', 'OPTIONS'])
def get_token():
    if request.method == 'OPTIONS':
        response = make_response()
        response.headers['Access-Control-Allow-Origin'] = '*'
        response.headers['Access-Control-Allow-Methods'] = 'GET,OPTIONS'
        response.headers['Access-Control-Allow-Headers'] = 'Content-Type,Authorization'
        return response

    identity = request.args.get('identity', f"user-{uuid.uuid4()}")
    name = request.args.get('name', "User")
    room_name = request.args.get('room') or f"room-{uuid.uuid4().hex[:8]}"

    token = api.AccessToken(LIVEKIT_API_KEY, LIVEKIT_API_SECRET) \
        .with_identity(identity) \
        .with_name(name) \
        .with_grants(api.VideoGrants(
            room_join=True,
            room=room_name,
            can_publish=True,
            can_subscribe=True,
            can_publish_data=True
        ))
    jwt = token.to_jwt()

    response = jsonify({"room": room_name, "token": jwt})
    response.headers['Access-Control-Allow-Origin'] = '*'
    return response

# Add this to your main code file (after the existing Flask routes)

# Replace your existing /call-route endpoint with this fixed version

@flask_app.route("/call-route", methods=["POST", "OPTIONS"])
def call_route_endpoint():
    """
    Endpoint to initiate outbound calls (single or multiple)
    
    Expected JSON body (single call):
    {
        "phone_number": "+1234567890",  # Required
        "sip_trunk_id": "trunk_xxx"     # Optional
    }
    
    Expected JSON body (multiple calls):
    {
        "phone_numbers": ["+1234567890", "+0987654321"],  # Required (array)
        "sip_trunk_id": "trunk_xxx",                       # Optional
        "max_concurrent": 5,                               # Optional (default: 5)
        "delay_between_batches": 0.5                       # Optional (default: 0.5 seconds)
    }
    
    Note: If both "phone_number" and "phone_numbers" are provided, "phone_numbers" takes precedence
    """
    if request.method == 'OPTIONS':
        response = make_response()
        response.headers['Access-Control-Allow-Origin'] = '*'
        response.headers['Access-Control-Allow-Methods'] = 'POST,OPTIONS'
        response.headers['Access-Control-Allow-Headers'] = 'Content-Type,Authorization'
        return response
    
    try:
        # FIXED: Force JSON parsing even if Content-Type is wrong
        data = None
        
        # Try to get JSON from request
        if request.is_json:
            data = request.get_json()
        else:
            # Try to parse as JSON anyway
            try:
                data = request.get_json(force=True)
            except:
                pass
        
        # If still no data, try reading raw data
        if not data:
            try:
                import json
                data = json.loads(request.data.decode('utf-8'))
            except:
                pass
        
        if not data:
            return jsonify({
                "success": False,
                "error": "Request body is required. Send JSON with 'phone_number' or 'phone_numbers' field."
            }), 400
        
        # Support both snake_case and camelCase
        sip_trunk_id = data.get("sip_trunk_id") or data.get("sipTrunkId")
        
        # Check for multiple calls first (phone_numbers takes precedence)
        phone_numbers = data.get("phone_numbers") or data.get("phoneNumbers")
        
        if phone_numbers:
            # Multiple calls mode
            if not isinstance(phone_numbers, list):
                return jsonify({
                    "success": False,
                    "error": "phone_numbers must be an array/list"
                }), 400
            
            if len(phone_numbers) == 0:
                return jsonify({
                    "success": False,
                    "error": "phone_numbers array cannot be empty"
                }), 400
            
            # Get optional parameters
            max_concurrent = data.get("max_concurrent", 5)
            delay_between_batches = data.get("delay_between_batches", 0.5)
            
            logger.info(f"[Call-Route] Initiating {len(phone_numbers)} calls (max_concurrent={max_concurrent})")
            
            # Run the async function for multiple calls
            try:
                from route import make_multiple_outbound_calls
                try:
                    loop = asyncio.get_running_loop()
                    import concurrent.futures
                    with concurrent.futures.ThreadPoolExecutor() as executor:
                        future = executor.submit(
                            asyncio.run, 
                            make_multiple_outbound_calls(
                                phone_numbers, 
                                sip_trunk_id, 
                                max_concurrent, 
                                delay_between_batches
                            )
                        )
                        results = future.result(timeout=300)  # 5 minute timeout for bulk calls
                except RuntimeError:
                    results = asyncio.run(
                        make_multiple_outbound_calls(
                            phone_numbers, 
                            sip_trunk_id, 
                            max_concurrent, 
                            delay_between_batches
                        )
                    )
            except Exception as async_error:
                logger.error(f"[Call-Route] Async error: {async_error}")
                import traceback
                logger.error(traceback.format_exc())
                return jsonify({
                    "success": False,
                    "error": f"Failed to execute calls: {str(async_error)}"
                }), 500
            
            # Process results
            successful = [r for r in results if r.get("success")]
            failed = [r for r in results if not r.get("success")]
            
            response = jsonify({
                "success": True,
                "message": f"Processed {len(results)} calls: {len(successful)} succeeded, {len(failed)} failed",
                "summary": {
                    "total": len(results),
                    "successful": len(successful),
                    "failed": len(failed)
                },
                "results": results
            })
            response.headers['Access-Control-Allow-Origin'] = '*'
            return response, 200
        
        else:
            # Single call mode (backward compatibility)
            phone_number = data.get("phone_number") or data.get("phoneNumber")
            
            if not phone_number:
                return jsonify({
                    "success": False,
                    "error": "phone_number or phone_numbers is required"
                }), 400
            
            logger.info(f"[Call-Route] Initiating single call to {phone_number}")
            
            # Run the async function
            try:
                try:
                    loop = asyncio.get_running_loop()
                    import concurrent.futures
                    with concurrent.futures.ThreadPoolExecutor() as executor:
                        future = executor.submit(asyncio.run, make_outbound_call(phone_number, sip_trunk_id))
                        participant = future.result(timeout=30)
                except RuntimeError:
                    participant = asyncio.run(make_outbound_call(phone_number, sip_trunk_id))
            except Exception as async_error:
                logger.error(f"[Call-Route] Async error: {async_error}")
                import traceback
                logger.error(traceback.format_exc())
                return jsonify({
                    "success": False,
                    "error": f"Failed to execute call: {str(async_error)}"
                }), 500
            
            if participant:
                logger.info(f"[Call-Route] Call successful: {participant.sip_call_id}")
                response = jsonify({
                    "success": True,
                    "message": "Call initiated successfully",
                    "data": {
                        "sip_call_id": participant.sip_call_id,
                        "participant_id": participant.participant_id,
                        "participant_identity": participant.participant_identity,
                        "room_name": participant.room_name
                    }
                })
                response.headers['Access-Control-Allow-Origin'] = '*'
                return response, 200
            else:
                logger.error(f"[Call-Route] Call failed for {phone_number}")
                return jsonify({
                    "success": False,
                    "error": "Failed to initiate call. Check server logs for details."
                }), 500
            
    except Exception as e:
        logger.error(f"[Call-Route] Error in endpoint: {e}")
        import traceback
        logger.error(traceback.format_exc())
        return jsonify({
            "success": False,
            "error": str(e)
        }), 500

        
@flask_app.route("/update-recipients", methods=["POST", "OPTIONS"])
def update_recipients_endpoint():
    """
    Endpoint to update recipient data
    """
    if request.method == 'OPTIONS':
        response = make_response()
        response.headers['Access-Control-Allow-Origin'] = '*'
        response.headers['Access-Control-Allow-Methods'] = 'POST,OPTIONS'
        response.headers['Access-Control-Allow-Headers'] = 'Content-Type,Authorization'
        return response
    
    try:
        data = request.get_json(force=True) if not request.is_json else request.get_json()
        
        if not data:
            response = jsonify({"success": False, "error": "Request body is required"})
            response.headers['Access-Control-Allow-Origin'] = '*'
            return response, 400
        
        recipients = data.get("recipients")
        if not recipients or not isinstance(recipients, list):
            response = jsonify({"success": False, "error": "recipients field is required and must be an array"})
            response.headers['Access-Control-Allow-Origin'] = '*'
            return response, 400
        
        validated_recipients = []
        for i, recipient in enumerate(recipients):
            required_fields = ['id', 'name', 'phone_number', 'region']
            for field in required_fields:
                if field not in recipient:
                    response = jsonify({"success": False, "error": f"Missing required field: {field}"})
                    response.headers['Access-Control-Allow-Origin'] = '*'
                    return response, 400
            
            phone = recipient['phone_number'].strip()
            if not phone.startswith('+'):
                phone = f"+{phone}"
            
            validated_recipients.append({
                "id": recipient['id'],
                "name": recipient['name'].strip(),
                "phone_number": phone,
                "region": recipient['region'],
                **{k: v for k, v in recipient.items() if k not in required_fields}
            })
        
        logger.info(f"[Update-Recipients] Updated {len(validated_recipients)} recipients")
        
        response = jsonify({
            "success": True,
            "message": f"Successfully updated {len(validated_recipients)} recipients",
            "recipients": validated_recipients
        })
        response.headers['Access-Control-Allow-Origin'] = '*'
        return response, 200
        
    except Exception as e:
        logger.error(f"[Update-Recipients] Error: {e}")
        response = jsonify({"success": False, "error": str(e)})
        response.headers['Access-Control-Allow-Origin'] = '*'
        return response, 500



# --- API: List available SIP trunks ---
@flask_app.route("/list-trunks", methods=["GET", "OPTIONS"])
def list_trunks_endpoint():
    """
    Endpoint to list all available SIP trunks
    
    Returns:
    {
        "success": true,
        "trunks": [
            {
                "name": "...",
                "id": "...",
                "outbound_address": "...",
                "caller_id": "..."
            }
        ]
    }
    """
    if request.method == 'OPTIONS':
        response = make_response()
        response.headers['Access-Control-Allow-Origin'] = '*'
        response.headers['Access-Control-Allow-Methods'] = 'GET,OPTIONS'
        response.headers['Access-Control-Allow-Headers'] = 'Content-Type,Authorization'
        return response
    
    try:
        # Import the list_trunks function from route.py
        from route import list_trunks
        
        # Run the async function
        try:
            loop = asyncio.get_running_loop()
            trunks = loop.run_until_complete(list_trunks())
        except RuntimeError:
            trunks = asyncio.run(list_trunks())
        
        trunk_list = []
        for trunk in trunks:
            caller_id = None
            if hasattr(trunk, 'outbound_number') and trunk.outbound_number:
                caller_id = trunk.outbound_number[0] if isinstance(trunk.outbound_number, list) else trunk.outbound_number
            elif hasattr(trunk, 'numbers') and trunk.numbers:
                caller_id = trunk.numbers[0] if isinstance(trunk.numbers, list) else trunk.numbers
            
            trunk_list.append({
                "name": trunk.name,
                "id": trunk.sip_trunk_id,
                "outbound_address": trunk.outbound_address,
                "caller_id": caller_id
            })
        
        return jsonify({
            "success": True,
            "trunks": trunk_list
        }), 200
        
    except Exception as e:
        logger.error(f"Error in list-trunks endpoint: {e}")
        return jsonify({
            "success": False,
            "error": str(e)
        }), 500

# --- Config Helper ---
CONFIG_PATH = "assistant_config.json"
DEFAULT_CONFIG = {
            "voice": "hi-IN-Chirp3-HD-Despina",
            "language": "hi-IN",
            "speed": 1.0,
            "prompt": SYSTEM_PROMPT,
            "temperature": 0.7,
            "guardrails" : SYSTEM_GUARDRAILS
        }
# --- Helpers ---
def load_config():
    if not os.path.exists(CONFIG_PATH):
        print("Config file not found. Using defaults.")
        return DEFAULT_CONFIG
    try:
        with open(CONFIG_PATH, "r", encoding="utf-8") as f:
            data = f.read().strip()
            if not data:
                print("Config file empty, using defaults")
                return DEFAULT_CONFIG
            
            parsed = json.loads(data)
            if not parsed:
                print("Config file has no values. Using defaults.")
                return DEFAULT_CONFIG
            return {**DEFAULT_CONFIG, **parsed}
    except Exception as e:
        print(f"Error loading config: {e}")
        return DEFAULT_CONFIG

def save_config(config):
    with open(CONFIG_PATH, "w") as f:
        json.dump(config, f, indent=2)

# --- API: Get Current Config ---
@flask_app.route("/config", methods=["GET"])
def get_config():
    return jsonify(load_config())

# --- API: Update Config (Deploy to All Rooms) ---
@flask_app.route("/config", methods=["POST"])
def update_config():
    config_update = request.json
    current_config = load_config()

    # Update only the keys present in the incoming request
    for key, value in config_update.items():
        current_config[key] = value
    save_config(current_config)
    return jsonify({"status": "updated", "new_config": current_config})

# --- API: Call Route - Make outbound call ---
# @flask_app.route("/call-route", methods=["POST", "OPTIONS"])
# def call_route():
#     if request.method == 'OPTIONS':
#         response = make_response()
#         response.headers['Access-Control-Allow-Origin'] = '*'
#         response.headers['Access-Control-Allow-Methods'] = 'POST,OPTIONS'
#         response.headers['Access-Control-Allow-Headers'] = 'Content-Type,Authorization'
#         return response
    
#     try:
#         data = request.get_json()
        
#         if not data:
#             return jsonify({
#                 "success": False,
#                 "error": "Request body is required"
#             }), 400
        
#         phone_number = data.get("phone_number") or data.get("phoneNumber")
#         sip_trunk_id = data.get("sip_trunk_id") or data.get("sipTrunkId")
        
#         if not phone_number:
#             return jsonify({
#                 "success": False,
#                 "error": "phone_number is required"
#             }), 400
        
#         # Run the async function
#         # Since Flask runs in a separate thread, we can safely use asyncio.run()
#         # However, if there's already an event loop in this thread, we'll handle it
#         try:
#             # Try to get the running loop first
#             asyncio.get_running_loop()
#             # If we get here, there's a running loop, so we need to use it
#             loop = asyncio.get_event_loop()
#             participant = loop.run_until_complete(make_outbound_call(phone_number, sip_trunk_id))
#         except RuntimeError:
#             # No running event loop, safe to use asyncio.run()
#             participant = asyncio.run(make_outbound_call(phone_number, sip_trunk_id))
        
#         if participant:
#             return jsonify({
#                 "success": True,
#                 "message": "Call initiated successfully",
#                 "data": {
#                     "sip_call_id": participant.sip_call_id,
#                     "participant_id": participant.participant_id,
#                     "participant_identity": participant.participant_identity,
#                     "room_name": participant.room_name
#                 }
#             }), 200
#         else:
#             return jsonify({
#                 "success": False,
#                 "error": "Failed to initiate call. Check server logs for details."
#             }), 500
            
#     except Exception as e:
#         logger.error(f"Error in call-route endpoint: {e}")
#         import traceback
#         logger.error(traceback.format_exc())
#         return jsonify({
#             "success": False,
#             "error": str(e)
#         }), 500

# --- Temporary in-memory playground store ---
# Key = room_name, Value = test config
playground_sessions = {}

# --- Helper: Fetch config for a given room ---
def get_config_for_room(room_name):
    # If it's a playground room, use its temporary config
    if room_name in playground_sessions:
        return playground_sessions[room_name]
    # Else fall back to saved config.json
    return load_config()


# ----------------- Data Models -----------------
class Language(Enum):
    ENGLISH = "english"
    HINDI = "hindi"

@dataclass
class Note:
    id: str
    role: str
    content: str
    timestamp: str
    language: Optional[str] = None

@dataclass
class UserData:
    ctx: Optional[JobContext] = None
    notes: List[Note] = field(default_factory=list)
    user_name: Optional[str] = None
    language_preference: Language = Language.ENGLISH
    sip_attrs: Dict[str, str] = field(default_factory=dict)
    started_at: Optional[str] = None
    started_at_dt: Optional[datetime] = None
    greeted: bool = False  # New flag to track if greeting was sent
    sip_call_answered: Optional[asyncio.Event] = None  # Event to track when SIP call is answered

RunContext_T = RunContext[UserData]

# ----------------- STT Setup -----------------
stt = STT(
    model="nova-3",
    language="multi",
    api_key=DEEPGRAM_API_KEY
)

# ----------------- Acmevoice Agent -----------------
class AcmevoiceAgent(Agent):
    def __init__(self, config = None) -> None:
        
        if config is None:
            config = load_config()
        
        instructions = config.get("prompt", SYSTEM_PROMPT)
        guardrails = config.get('guardrails', SYSTEM_GUARDRAILS)
        
        if guardrails:
            instructions += f"\n\nGuardrails:\n{guardrails}"
        
        super().__init__(
            instructions=instructions,
            stt=stt,
            llm=google.LLM(model="gemini-2.5-flash", temperature=config.get("temperature", 0.8)),
            tts=google.TTS(
                voice_name=config.get("voice", "hi-IN-Chirp3-HD-Despina"),
                language=config.get("language", "hi-IN"),
                speaking_rate=config.get("speed", 1.0),
            ),
            vad=silero.VAD.load(
                activation_threshold=0.4,
    min_silence_duration=0.2,
    min_speech_duration=0.03,
    prefix_padding_duration=0.3
            )
        )

    async def _set_language_directive(self, lang_pref: Language):
        chat_ctx = self.chat_ctx.copy()
        chat_ctx.items = [i for i in chat_ctx.items if not (i.role == "system" and "respond in" in i.content)]

        if lang_pref == Language.HINDI:
            chat_ctx.add_message(role="system", content="You should now respond in Hindi.")
            self.tts.voice_name = "hi-IN-Chirp3-HD-Despina"
            self.tts.language = "hi-IN"
        else:
            chat_ctx.add_message(role="system", content="You should now respond in English.")
            self.tts.voice_name = "en-US-Chirp3-HD-Despina"
            self.tts.language = "en-US"

        await self.update_chat_ctx(chat_ctx)

    async def on_enter(self) -> None:
        # Check if greeting was already sent
        if self.session.userdata.greeted:
            logger.info("Greeting already sent, skipping on_enter greeting")
            return

        chat_ctx = self.chat_ctx.copy()
        if not any(i.role == "system" for i in chat_ctx.items):
            chat_ctx.add_message(role="system", content=SYSTEM_PROMPT)
            await self.update_chat_ctx(chat_ctx)

        # For SIP calls, wait for the call to be answered before greeting
        sip_attrs = self.session.userdata.sip_attrs or {}
        is_sip_call = bool(sip_attrs.get("sip.callID"))
        
        if is_sip_call:
            logger.info("SIP call detected, waiting for call to be answered before greeting...")
            # Wait for call to be answered (use event or check status)
            call_answered = await self._wait_for_sip_call_answered(timeout=30.0)
            if call_answered:
                logger.info("✅ SIP call answered, proceeding with greeting")
            else:
                logger.warning("⚠️ SIP call not answered within timeout, greeting anyway")

        greet_default = "Hello! I'm Acmevoice, your AI assistant. Would you like to continue in English or Hindi?"
        greet = load_config().get("greeting", greet_default)
        
        try:
            await self.session.say(greet)
            chat_ctx.add_message(role="assistant", content=greet)
            await self.update_chat_ctx(chat_ctx)
            self.session.userdata.greeted = True  # Mark greeting as sent
            logger.info("Initial greeting sent")
        except Exception as e:
            logger.error(f"Error sending greeting: {e}", exc_info=True)
            # Don't raise - allow session to continue

    async def _wait_for_sip_call_answered(self, timeout: float = 30.0) -> bool:
        """
        Wait for SIP call to be answered before greeting
        Returns True if call is answered, False if timeout
        """
        # Check if already answered
        sip_attrs = self.session.userdata.sip_attrs or {}
        call_status = sip_attrs.get("sip.callStatus", "").lower()
        
        if call_status in ["answered", "in-progress", "connected", "active"]:
            logger.info(f"Call already answered (status: {call_status})")
            return True
        
        # Use event if available (set by entrypoint)
        sip_call_answered = self.session.userdata.sip_call_answered
        if sip_call_answered:
            try:
                await asyncio.wait_for(sip_call_answered.wait(), timeout=timeout)
                logger.info("SIP call answered event received")
                return True
            except asyncio.TimeoutError:
                logger.warning(f"Timeout waiting for SIP call answered event ({timeout}s)")
        
        # Fallback: Poll call status
        import time
        start_time = time.time()
        while (time.time() - start_time) < timeout:
            sip_attrs = self.session.userdata.sip_attrs or {}
            call_status = sip_attrs.get("sip.callStatus", "").lower()
            
            if call_status in ["answered", "in-progress", "connected", "active"]:
                logger.info(f"Call answered (status: {call_status})")
                return True
            
            await asyncio.sleep(0.5)  # Check every 500ms
        
        logger.warning(f"Timeout waiting for SIP call to be answered ({timeout}s)")
        return False

    async def on_transcript(self, segment) -> None:
        ud = self.session.userdata
        lang_code = (segment.language or "").lower()
        transcript_text = (segment.text or "").strip()

        if lang_code.startswith("hi") and ud.language_preference != Language.HINDI:
            if any('\u0900' <= char <= '\u097F' for char in transcript_text):
                ud.language_preference = Language.HINDI
                await self._set_language_directive(Language.HINDI)
                await self.session.say("ठीक है, अब हम हिंदी में बात करेंगे।")
        elif lang_code.startswith("en") and ud.language_preference != Language.ENGLISH:
            ud.language_preference = Language.ENGLISH
            await self._set_language_directive(Language.ENGLISH)
            await self.session.say("Sure, I'll continue in English.")

        try:
            await super().on_transcript(segment)
        except asyncio.CancelledError:
            logger.warning("on_transcript cancelled, cleaning up")
            raise
        except Exception as e:
            logger.error(f"Error in on_transcript: {e}")
            raise

# ----------------- Entrypoint -----------------
async def entrypoint(ctx: JobContext):
    # Initialize variables that need to be accessible in finally block
    room_disconnected = None
    session = None
    shutdown_hook = None
    
    try:
        await ctx.connect()

        # Load correct config (playground or saved)
        config = get_config_for_room(ctx.room.name)
        
        session = AgentSession[UserData](userdata=UserData(ctx=ctx))
        session.userdata.started_at_dt = _utcnow()
        session.userdata.started_at = _utc_iso(session.userdata.started_at_dt)

        participant = await ctx.wait_for_participant()

        if participant.kind == rtc.ParticipantKind.PARTICIPANT_KIND_SIP:
            session.userdata.sip_attrs = dict(participant.attributes or {})
            logger.info(f"[SIP:init] {session.userdata.sip_attrs}")
            def g(k): return session.userdata.sip_attrs.get(k)
            logger.info(
                "[SIP:init] phoneNumber=%s | callID=%s | callStatus=%s | trunkID=%s | trunkPhoneNumber=%s | ruleID=%s",
                g("sip.phoneNumber"), g("sip.callID"), g("sip.callStatus"),
                g("sip.trunkID"), g("sip.trunkPhoneNumber"), g("sip.ruleID"),
            )
        else:
            logger.info(f"[SIP:init] First participant is not SIP (kind={participant.kind}); attributes={participant.attributes}")

        # Event to track when SIP call is answered
        sip_call_answered = asyncio.Event()
        session.userdata.sip_call_answered = sip_call_answered
        
        @ctx.room.on("participant_attributes_changed")
        def on_attrs_changed(changed_attributes: dict, p: rtc.Participant):
            if p.kind == rtc.ParticipantKind.PARTICIPANT_KIND_SIP:
                session.userdata.sip_attrs.update(changed_attributes or {})
                call_status = changed_attributes.get("sip.callStatus", "").lower()
                logger.info(f"[SIP:update] changed={changed_attributes} | callStatus={call_status}")
                
                # Signal that call is answered
                if call_status in ["answered", "in-progress", "connected", "active"]:
                    if sip_call_answered and not sip_call_answered.is_set():
                        logger.info(f"✅ SIP call answered! (status: {call_status})")
                        sip_call_answered.set()
        
        # Also check when audio tracks are published (indicates call is answered)
        @ctx.room.on("track_published")
        def on_track_published(publication: rtc.RemoteTrackPublication, participant: rtc.RemoteParticipant):
            if participant.kind == rtc.ParticipantKind.PARTICIPANT_KIND_SIP:
                if publication.kind == rtc.TrackKind.KIND_AUDIO:
                    if sip_call_answered and not sip_call_answered.is_set():
                        logger.info("✅ SIP participant published audio track - call is answered")
                        sip_call_answered.set()

        # Create an event to track when room disconnects
        room_disconnected = asyncio.Event()

        @ctx.room.on("disconnected")
        def on_room_disconnected(reason: str):
            logger.info(f"🔌 Agent received 'disconnected' event, reason: {reason}")
            room_disconnected.set()

        async def shutdown_hook(reason: str):
            logger.info(f"Shutdown hook triggered, reason: {reason}")
            try:
                inserted_id = save_session_to_mongo(session, ctx.room.name)
                if inserted_id:
                    logger.info(f"Saved session to MongoDB, _id: {inserted_id}")
            except Exception as e:
                logger.error(f"Failed to save session to MongoDB: {e}")

        ctx.add_shutdown_callback(shutdown_hook)

        await session.start(agent=AcmevoiceAgent(config = config), room=ctx.room)
        # Removed session.generate_reply to avoid duplicate greeting
        logger.info("Session started, waiting for user interaction")
        
        # Keep the entrypoint alive until room disconnects or is cancelled
        try:
            # Wait for room to disconnect (this will be set by the event handler)
            await room_disconnected.wait()
            logger.info("Room disconnected, cleaning up session")
        except asyncio.CancelledError:
            logger.warning("Entrypoint cancelled while waiting for room disconnect")
            raise
    except asyncio.CancelledError:
        logger.warning("Entrypoint cancelled")
        raise
    except Exception as e:
        logger.error(f"Error in entrypoint: {e}")
        raise
    finally:
        # Only call shutdown_hook if session was created but room disconnect event wasn't set
        # This handles cleanup for errors that occur before session fully starts
        # Normal disconnection will be handled by the shutdown callback
        if session is not None and shutdown_hook is not None:
            if room_disconnected is None or not room_disconnected.is_set():
                try:
                    await shutdown_hook("entrypoint finally block (error cleanup)")
                except Exception as e:
                    logger.error(f"Error in finally block shutdown hook: {e}")

if __name__ == "__main__":
    import threading

    def run_flask():
        """
        Start the Flask app on a browser-safe HTTP port.
        Chrome/Edge block port 5061 as 'unsafe', which breaks frontend requests.
        """
        port = int(os.getenv("FLASK_PORT", 8000))
        try:
            from waitress import serve
            serve(flask_app, host="0.0.0.0", port=port)
        except ImportError:
            flask_app.run(host="0.0.0.0", port=port)

    threading.Thread(target=run_flask, daemon=True).start()

    room_name = os.getenv("ROOM_NAME", "common-acmevoice-room")
    agent_identity = os.getenv("AGENT_IDENTITY", f"common-acmevoice-{uuid.uuid4().hex[:8]}")

    cli.run_app(
        WorkerOptions(
            entrypoint_fnc=entrypoint,
            agent_name="twilio-out"
        )
    )

