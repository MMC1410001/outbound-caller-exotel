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
from datetime import datetime, timezone, timedelta
import urllib.parse
# APScheduler
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.jobstores.mongodb import MongoDBJobStore
from pytz import utc

from pymongo import MongoClient
import asyncio
from livekit.agents import JobContext, WorkerOptions, cli
from livekit.agents.llm import function_tool
from livekit.agents.voice import Agent, AgentSession, RunContext
from livekit.plugins import google, silero, elevenlabs, openai
from livekit.plugins.deepgram import STT
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from livekit import api
from livekit import rtc
from route import make_outbound_call

# ----------------- Load YAML Prompt -----------------
with open("prompt.yaml", encoding="utf-8") as fh:
    loaded_data = yaml.safe_load(fh)
    SYSTEM_PROMPT: str = loaded_data.get("prompt")
    SYSTEM_GUARDRAILS : str = loaded_data.get("guardrails", "")

import time

# ----------------- Logging & Environment -----------------
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("twilio")

import pymongo
try:
    logger.info(f"DEBUG: Active PyMongo Version: {pymongo.__version__}")
except:
    pass

load_dotenv()
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = "accounts_key.json"

LIVEKIT_API_KEY = os.getenv("LIVEKIT_API_KEY")
LIVEKIT_API_SECRET = os.getenv("LIVEKIT_API_SECRET")
DEEPGRAM_API_KEY = os.getenv("DEEPGRAM_API_KEY")
ELEVENLABS_API_KEY = os.getenv("ELEVENLABS_API_KEY")
ELEVENLABS_VOICE_ID = os.getenv("ELEVENLABS_VOICE_ID", "")

if not LIVEKIT_API_KEY or not LIVEKIT_API_SECRET:
    raise RuntimeError("LIVEKIT_API_KEY and LIVEKIT_API_SECRET must be set as environment variables.")

if not DEEPGRAM_API_KEY:
    raise RuntimeError("DEEPGRAM_API_KEY must be set as an environment variable.")
if not ELEVENLABS_API_KEY:
    raise RuntimeError("ELEVENLABS_API_KEY must be set as an environment variable.")

# ---------------- MongoDB (env-driven) ----------------
MONGO_USER = os.getenv("MONGO_USER", "admin")
MONGO_PASS = os.getenv("MONGO_PASS", "AcmeaiPharma@123")
MONGO_HOST = os.getenv("MONGO_HOST", "203.0.113.10")
MONGO_PORT = int(os.getenv("MONGO_PORT", "27017"))
MONGO_DB = os.getenv("MONGO_DB", "acmevoice_db")
MONGO_AUTHDB = os.getenv("MONGO_AUTHDB", "admin")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "twilio_outbound_session")

_u = urllib.parse.quote_plus(MONGO_USER)
_p = urllib.parse.quote_plus(MONGO_PASS)
MONGO_URI = f"mongodb://{_u}:{_p}@{MONGO_HOST}:{MONGO_PORT}/{MONGO_DB}?authSource={MONGO_AUTHDB}"

# Global clients
mongo_client = None
scheduler = None

# Retry logic for MongoDB connection
max_retries = 1
for attempt in range(max_retries):
    try:
        logger.info(f"Connecting to MongoDB (Attempt {attempt+1}/{max_retries})...")
        # Increased timeout to 30s
        mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=30000, connectTimeoutMS=30000)
        # Test connection on startup
        mongo_client.admin.command('ismaster')
        logger.info(f"✅ Successfully connected to MongoDB at {MONGO_HOST}")
        
        # Initialize Scheduler with MongoDB persistence
        jobstores = {
            'default': MongoDBJobStore(client=mongo_client, database=MONGO_DB, collection='scheduled_jobs')
        }
        scheduler = BackgroundScheduler(jobstores=jobstores, timezone=utc)
        scheduler.start()
        logger.info("✅ APScheduler started with MongoDBJobStore")
        break # Success
    except Exception as e:
        logger.warning(f"⚠️ Connection attempt {attempt+1} failed: {e}")
        if attempt < max_retries - 1:
            time.sleep(2) # Wait before retry
        else:
            logger.error(f"❌ Failed to connect to MongoDB after {max_retries} attempts. Scheduler disabled.")
            # mongo_client = None # Optional: keep it to allow background retries by pymongo itself 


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

def save_session_to_mongo(session: AgentSession["UserData"], room_name: str, batch_id: Optional[str] = None) -> Optional[str]:
    """Persist transcripts + SIP attributes including duration."""
    try:
        # FIX #1: Always use session.userdata.batch_id as fallback if batch_id param is None
        # This ensures batch_id from room metadata is never lost
        final_batch_id = batch_id or session.userdata.batch_id
        
        if not final_batch_id:
            logger.warning(f"[Mongo] ⚠️  No batch_id available for room {room_name} - recording will not be linked to a batch")
        else:
            logger.info(f"[Mongo] ✅ Saving recording with batch_id: {final_batch_id}")
        
        with MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000) as client:
            db = client[MONGO_DB]
            collection = db[MONGO_COLLECTION]

            started_dt = session.userdata.started_at_dt or _utcnow()
            ended_dt = _utcnow()
            duration_seconds = int((ended_dt - started_dt).total_seconds())

            doc = {
                "session_id": str(uuid.uuid4()),
                "batch_id": final_batch_id,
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

def process_batch_task(batch_id: str, phone_numbers: List[str], sip_trunk_id: str, max_concurrent: int = 5, delay: float = 0.5):
    """
    Task to be executed by APScheduler (or immediately).
    Handles both single and batch calls based on list length.
    """
    logger.info(f"[Task] Processing batch {batch_id} with {len(phone_numbers)} numbers")
    
    # DB Setup (safe)
    db = None
    batches_collection = None
    try:
        if mongo_client is not None:
            db = mongo_client[MONGO_DB]
            batches_collection = db["call_batches"]
            # Update status to running
            batches_collection.update_one(
                {"batch_id": batch_id}, 
                {"$set": {"status": "in_progress", "started_at": _utc_iso()}}
            )
    except Exception as e:
        logger.warning(f"[Task] DB update failed: {e}")

    # Execution
    try:
        # Import inside function to avoid circular deps if any, and ensure thread safety
        from route import make_multiple_outbound_calls, make_outbound_call
        import asyncio
        import concurrent.futures

        if len(phone_numbers) == 1:
            # Single Call
            phone = phone_numbers[0]
            try:
                loop = asyncio.get_running_loop()
                with concurrent.futures.ThreadPoolExecutor() as executor:
                    future = executor.submit(asyncio.run, make_outbound_call(phone, sip_trunk_id, batch_id))
                    participant = future.result(timeout=30)
            except RuntimeError:
                participant = asyncio.run(make_outbound_call(phone, sip_trunk_id, batch_id))
            
            if participant and batches_collection is not None:
                batches_collection.update_one(
                    {"batch_id": batch_id}, 
                    {"$set": {"status": "completed", "completed_at": _utc_iso(), "sip_call_id": participant.sip_call_id}}
                )
            elif batches_collection is not None:
                batches_collection.update_one({"batch_id": batch_id}, {"$set": {"status": "failed"}})
                
        else:
            # Batch Call
            try:
                loop = asyncio.get_running_loop()
                with concurrent.futures.ThreadPoolExecutor() as executor:
                    future = executor.submit(
                        asyncio.run, 
                        make_multiple_outbound_calls(phone_numbers, sip_trunk_id, max_concurrent, delay, batch_id)
                    )
                    results = future.result(timeout=300)
            except RuntimeError:
                results = asyncio.run(
                    make_multiple_outbound_calls(phone_numbers, sip_trunk_id, max_concurrent, delay, batch_id)
                )

            if batches_collection is not None:
                successful = [r for r in results if r.get("success")]
                batches_collection.update_one(
                    {"batch_id": batch_id},
                    {"$set": {
                        "status": "completed", 
                        "completed_at": _utc_iso(),
                        "success_count": len(successful),
                        "fail_count": len(results) - len(successful)
                    }}
                )

    except Exception as e:
        logger.error(f"[Task] Execution failed: {e}")
        if batches_collection is not None:
            batches_collection.update_one({"batch_id": batch_id}, {"$set": {"status": "failed", "error": str(e)}})

# ---------------- FastAPI app for token generation ----------------
app = FastAPI()
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/getToken")
def get_token(identity: Optional[str] = None, name: str = "User", room: Optional[str] = None):
    identity = identity or f"user-{uuid.uuid4()}"
    room_name = room or f"room-{uuid.uuid4().hex[:8]}"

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

    return {"room": room_name, "token": jwt}

# Add this to your main code file (after the existing API routes)

# Replace your existing /call-route endpoint with this fixed version

@app.post("/call-route")
async def call_route_endpoint(request: Request):
    try:
        body = await request.body()
        data = await request.json() if body else {}
        if not data:
            return JSONResponse({"success": False, "error": "Request body is required"}, status_code=400)
        
        sip_trunk_id = data.get("sip_trunk_id") or data.get("sipTrunkId")
        phone_numbers = data.get("phone_numbers") or data.get("phoneNumbers")
        scheduled_at_str = data.get("scheduled_at") # ISO 8601 string
        
        logger.info(f"DEBUG: Incoming payload keys: {list(data.keys())}")
        logger.info(f"DEBUG: scheduled_at_str value: {scheduled_at_str}")
        
        # Validate input
        if not phone_numbers:
             return JSONResponse({"success": False, "error": "phone_numbers/phone_number required"}, status_code=400)

        # Normalize single/multiple
        target_numbers = []
        is_batch = False
        if isinstance(phone_numbers, str):
            target_numbers = [phone_numbers]
        elif isinstance(phone_numbers, list):
            target_numbers = phone_numbers
            is_batch = True
        elif data.get("phone_number"):
            target_numbers = [data.get("phone_number")]
        
        # DB Setup (Safe)
        db = None
        batches_collection = None
        try:
            if mongo_client is not None:
                mongo_client.admin.command('ismaster') 
                db = mongo_client[MONGO_DB]
                batches_collection = db["call_batches"]
        except Exception as e:
            logger.warning(f"⚠️ MongoDB unreachable: {e}")

        batch_id = str(uuid.uuid4())
        created_at = _utc_iso()
        
        # Initial DB Record
        status = "scheduled" if scheduled_at_str else "in_progress"
        batch_doc = {
            "batch_id": batch_id,
            "name": data.get("name", f"{'Batch' if is_batch else 'Call'} {created_at}"),
            "type": "batch" if is_batch else "single",
            "status": status,
            "recipient_count": len(target_numbers),
            "created_at": created_at,
            "recipients": [{"phone": p} for p in target_numbers],
            "scheduled_at": scheduled_at_str
        }
        
        if batches_collection is not None:
            try:
                batches_collection.insert_one(batch_doc)
            except Exception as e:
                logger.error(f"Failed to insert batch: {e}")

        # --- A. Scheduled Execution ---
        if scheduled_at_str:
            if not scheduler:
                return JSONResponse({"success": False, "error": "Scheduler not available"}, status_code=500)
            
            run_date = datetime.fromisoformat(scheduled_at_str.replace("Z", "+00:00"))
            
            scheduler.add_job(
                process_batch_task, 
                'date', 
                run_date=run_date, 
                args=[batch_id, target_numbers, sip_trunk_id, data.get("max_concurrent", 5), data.get("delay_between_batches", 0.5)],
                id=batch_id,
                replace_existing=True
            )
            
            logger.info(f"✅ Scheduled batch {batch_id} for {run_date}")
            return JSONResponse({
                "success": True, 
                "message": f"Call scheduled for {run_date}",
                "batch_id": batch_id
            })

        # --- B. Immediate Execution ---
        # (Reusing process_batch_task logic inline if we want to return results, 
        #  OR just calling the task deeply. Reusing inline logic to match old return signature)
        
        # Import inside handler
        from route import make_multiple_outbound_calls, make_outbound_call
        import asyncio
        import concurrent.futures

        # Single Call
        if not is_batch:
            phone = target_numbers[0]
            try:
                loop = asyncio.get_running_loop()
                with concurrent.futures.ThreadPoolExecutor() as executor:
                    future = executor.submit(asyncio.run, make_outbound_call(phone, sip_trunk_id, batch_id))
                    participant = future.result(timeout=30)
            except RuntimeError:
                participant = asyncio.run(make_outbound_call(phone, sip_trunk_id, batch_id))

            if participant:
                if batches_collection is not None:
                    try:
                        batches_collection.update_one({"batch_id": batch_id}, {"$set": {"status": "completed", "completed_at": _utc_iso(), "sip_call_id": participant.sip_call_id}})
                    except Exception as e:
                        logger.error(f"Failed to update single call status: {e}")
                
                return JSONResponse({
                    "success": True,
                    "message": "Call initiated",
                    "data": {"sip_call_id": participant.sip_call_id}
                })
            else:
                 if batches_collection is not None:
                    try:
                        batches_collection.update_one({"batch_id": batch_id}, {"$set": {"status": "failed"}})
                    except:
                        pass
                 return JSONResponse({"success": False, "error": "Call failed"}, status_code=500)

        # Batch Call
        else:
            max_concurrent = data.get("max_concurrent", 5)
            delay = data.get("delay_between_batches", 0.5)
            
            try:
                loop = asyncio.get_running_loop()
                with concurrent.futures.ThreadPoolExecutor() as executor:
                    future = executor.submit(
                        asyncio.run, 
                        make_multiple_outbound_calls(target_numbers, sip_trunk_id, max_concurrent, delay, batch_id)
                    )
                    results = future.result(timeout=300)
            except RuntimeError:
                results = asyncio.run(
                    make_multiple_outbound_calls(target_numbers, sip_trunk_id, max_concurrent, delay, batch_id)
                )
            
            # Update DB
            if batches_collection is not None:
                successful = [r for r in results if r.get("success")]
                batches_collection.update_one(
                    {"batch_id": batch_id},
                    {"$set": {
                        "status": "completed",
                        "success_count": len(successful),
                        "fail_count": len(results) - len(successful)
                    }}
                )

            return JSONResponse({
                "success": True,
                "message": f"Processed {len(results)} calls",
                "results": results
            })

    except Exception as e:
        logger.error(f"[Call-Route] Error: {e}")
        return JSONResponse({"success": False, "error": str(e)}, status_code=500)

# @app.get("/batches")
# def get_batches():
#     try:
#         # Use global client
#         db = mongo_client[MONGO_DB]
#         batches = list(db["call_batches"].find({}, {"_id": 0}).sort("created_at", -1))
#         return {"success": True, "batches": batches}
#     except Exception as e:
#         logger.error(f"Error fetching batches: {e}")
#         return JSONResponse({"success": False, "error": str(e)}, status_code=500)
@app.get("/batches")
def get_batches():
    """
    Get summary of all batches with recording counts
    
    Returns:
    {
        "success": true,
        "count": 5,
        "batches": [
            {
                "batch_id": "...",
                "name": "...",
                "status": "...",
                "type": "batch" or "single",
                "recipient_count": 10,
                "recordings_count": 8,
                "success_count": 7,
                "fail_count": 1,
                "created_at": "...",
                "completed_at": "..."
            }
        ]
    }
    """
    try:
        db = mongo_client[MONGO_DB]
        batches_collection = db["call_batches"]
        recordings_collection = db[MONGO_COLLECTION]
        
        # Fetch all batches
        batches = list(
            batches_collection.find({}, {"_id": 0})
            .sort("created_at", -1)
        )
        
        # Enrich each batch with recording count
        for batch in batches:
            batch_id = batch.get("batch_id")
            if batch_id:
                # Count recordings for this batch
                recordings_count = recordings_collection.count_documents(
                    {"batch_id": batch_id}
                )
                batch["recordings_count"] = recordings_count
                
                # If success/fail counts are missing, calculate from recordings
                if "success_count" not in batch or "fail_count" not in batch:
                    # A recording is successful if it has a transcript with content
                    successful_recordings = recordings_collection.count_documents({
                        "batch_id": batch_id,
                        "transcript": {"$exists": True, "$ne": [], "$not": {"$size": 0}}
                    })
                    batch["success_count"] = successful_recordings
                    batch["fail_count"] = recordings_count - successful_recordings
            else:
                batch["recordings_count"] = 0
        
        logger.info(f"[Batches] Fetched {len(batches)} batches with recording counts")
        
        return JSONResponse({
            "success": True,
            "count": len(batches),
            "batches": batches
        }, status_code=200)
        
    except Exception as e:
        logger.error(f"[Batches] Error fetching batches: {e}")
        return JSONResponse({
            "success": False,
            "error": str(e)
        }, status_code=500)

@app.get("/recordings")
def get_recordings(batch_id: Optional[str] = None, limit: int = 100):
    """
    Fetch recordings from MongoDB, optionally filtered by batch_id
    
    Query Parameters:
    - batch_id: Optional filter to get recordings for a specific batch
    - limit: Maximum number of recordings to return (default: 100)
    
    Returns:
    {
        "success": true,
        "count": 10,
        "recordings": [
            {
                "session_id": "...",
                "batch_id": "...",
                "room": {...},
                "sip": {...},
                "transcript": [...],
                "duration": {...},
                "started_at": "...",
                "ended_at": "..."
            }
        ]
    }
    
    Examples:
    - GET /recordings - Get all recordings (up to 100)
    - GET /recordings?batch_id=abc123 - Get recordings for specific batch
    - GET /recordings?limit=50 - Get latest 50 recordings
    """
    try:
        db = mongo_client[MONGO_DB]
        collection = db[MONGO_COLLECTION]
        
        # Build query filter
        query_filter = {}
        if batch_id:
            query_filter["batch_id"] = batch_id
            logger.info(f"[Recordings] Fetching recordings for batch_id: {batch_id}")
        else:
            logger.info("[Recordings] Fetching all recordings")
        
        # Fetch recordings, sorted by most recent first
        recordings = list(
            collection.find(query_filter, {"_id": 0})
            .sort("started_at", -1)
            .limit(limit)
        )
        
        logger.info(f"[Recordings] Found {len(recordings)} recordings")
        
        return JSONResponse({
            "success": True,
            "count": len(recordings),
            "recordings": recordings
        }, status_code=200)
        
    except Exception as e:
        logger.error(f"[Recordings] Error fetching recordings: {e}")
        return JSONResponse({
            "success": False,
            "error": str(e)
        }, status_code=500)


@app.get("/batches/{batch_id}/recordings")
def get_batch_with_recordings(batch_id: str):
    """
    Fetch a specific batch with all its recordings
    
    Path Parameters:
    - batch_id: The batch ID to fetch
    
    Returns:
    {
        "success": true,
        "batch": {
            "batch_id": "...",
            "name": "...",
            "status": "...",
            "type": "batch" or "single",
            "recipient_count": 10,
            "recordings_count": 8,
            "success_count": 7,
            "fail_count": 1,
            "created_at": "...",
            "started_at": "...",
            "completed_at": "...",
            "recipients": [...],
            "recordings": [
                {
                    "session_id": "...",
                    "sip": {...},
                    "transcript": [...],
                    "duration": {...},
                    "started_at": "...",
                    "ended_at": "..."
                }
            ]
        }
    }
    
    Example:
    - GET /batches/abc123/recordings
    """
    try:
        db = mongo_client[MONGO_DB]
        batches_collection = db["call_batches"]
        recordings_collection = db[MONGO_COLLECTION]
        
        # Fetch batch info
        batch = batches_collection.find_one(
            {"batch_id": batch_id},
            {"_id": 0}
        )
        
        if not batch:
            logger.warning(f"[Batch Recordings] Batch {batch_id} not found")
            return JSONResponse({
                "success": False,
                "error": f"Batch {batch_id} not found"
            }, status_code=404)
        
        # Convenience: extract recipient phone list (for debugging/visibility and fallback)
        recipient_phones = [r.get("phone") for r in batch.get("recipients", []) if r.get("phone")]
        batch["recipient_phones"] = recipient_phones

        # Fetch all recordings for this batch
        recordings = list(
            recordings_collection.find(
                {"batch_id": batch_id},
                {"_id": 0}
            ).sort("started_at", 1)  # Chronological order
        )

        # FIX #2: Fallback query - only match orphaned recordings (no batch_id) within strict time window
        # CRITICAL: Only include recordings that don't have a batch_id to avoid collisions
        if not recordings:
            logger.warning(f"[Batch Recordings] ⚠️  No recordings found with batch_id={batch_id}. Attempting fallback match by phone number + time window.")
            try:
                if recipient_phones:
                    batch_created_at = batch.get("created_at")
                    batch_started_at = batch.get("started_at") or batch_created_at
                    
                    if batch_started_at:
                        try:
                            # Parse batch creation/start time
                            batch_time = datetime.fromisoformat(batch_started_at.replace("Z", "+00:00"))
                            # Strict time window: 1 hour before batch start, 2 hours after
                            time_window_start = batch_time - timedelta(hours=1)
                            time_window_end = batch_time + timedelta(hours=2)
                            
                            # Build query: phone matches AND (no batch_id OR batch_id is null) AND within time window
                            # IMPORTANT: Exclude recordings that already have a different batch_id
                            fallback_query = {
                                "sip.phoneNumber": {"$in": recipient_phones},
                                "$or": [
                                    {"batch_id": {"$exists": False}},
                                    {"batch_id": None}
                                ],
                                "started_at": {
                                    "$gte": time_window_start.isoformat().replace("+00:00", "Z"),
                                    "$lte": time_window_end.isoformat().replace("+00:00", "Z")
                                }
                            }
                            
                            fallback = list(
                                recordings_collection.find(
                                    fallback_query,
                                    {"_id": 0}
                                ).sort("started_at", 1)
                            )
                            
                            if fallback:
                                batch["recordings_fallback"] = True
                                recordings = fallback
                                logger.warning(f"[Batch Recordings] ⚠️  Using fallback: found {len(fallback)} orphaned recordings for batch {batch_id} (matched by phone + time window). These recordings were missing batch_id and should be migrated.")
                            else:
                                logger.info(f"[Batch Recordings] No orphaned recordings found in fallback query for batch {batch_id}")
                        except Exception as time_error:
                            logger.warning(f"[Batch Recordings] Time-based fallback failed: {time_error}")
                    else:
                        logger.info(f"[Batch Recordings] No batch time available, skipping fallback for batch {batch_id}")
                else:
                    logger.info(f"[Batch Recordings] No recipient phones available for fallback matching")
            except Exception as e:
                logger.warning(f"[Batch Recordings] Fallback lookup failed for batch {batch_id}: {e}")
        else:
            # FIX #2: Validate that all recordings have the correct batch_id
            recordings_without_batch = [r for r in recordings if r.get("batch_id") != batch_id]
            if recordings_without_batch:
                logger.warning(f"[Batch Recordings] ⚠️  Found {len(recordings_without_batch)} recordings with mismatched batch_id. This should not happen if batch_id is properly set.")
        
        # Add recordings to batch data
        batch["recordings"] = recordings
        batch["recordings_count"] = len(recordings)
        
        # Calculate completion stats if not already present
        if "success_count" not in batch or "fail_count" not in batch:
            # Count successful recordings (those with transcripts)
            successful = sum(1 for r in recordings if r.get("transcript") and len(r.get("transcript", [])) > 0)
            batch["success_count"] = successful
            batch["fail_count"] = len(recordings) - successful
        
        logger.info(f"[Batch Recordings] Found batch {batch_id} with {len(recordings)} recordings")
        
        return JSONResponse({
            "success": True,
            "batch": batch
        }, status_code=200)
        
    except Exception as e:
        logger.error(f"[Batch Recordings] Error fetching batch recordings: {e}")
        return JSONResponse({
            "success": False,
            "error": str(e)
        }, status_code=500)

@app.get("/recordings/stats")
def get_recordings_stats():
    """
    Get overall statistics about recordings
    
    Returns:
    {
        "success": true,
        "stats": {
            "total_recordings": 150,
            "total_batches": 25,
            "recordings_with_batch": 140,
            "recordings_without_batch": 10,
            "total_duration_seconds": 45000,
            "total_duration_hms": "12:30:00",
            "average_duration_seconds": 300,
            "latest_recording": "2026-01-12T10:30:00Z",
            "oldest_recording": "2026-01-01T08:00:00Z"
        }
    }
    """
    try:
        db = mongo_client[MONGO_DB]
        recordings_collection = db[MONGO_COLLECTION]
        batches_collection = db["call_batches"]
        
        # Count total recordings
        total_recordings = recordings_collection.count_documents({})
        
        # Count recordings with batch_id
        recordings_with_batch = recordings_collection.count_documents(
            {"batch_id": {"$exists": True, "$ne": None}}
        )
        recordings_without_batch = total_recordings - recordings_with_batch
        
        # Count total batches
        total_batches = batches_collection.count_documents({})
        
        # Calculate duration statistics
        pipeline = [
            {
                "$group": {
                    "_id": None,
                    "total_duration": {"$sum": "$duration.seconds"},
                    "avg_duration": {"$avg": "$duration.seconds"},
                    "latest": {"$max": "$started_at"},
                    "oldest": {"$min": "$started_at"}
                }
            }
        ]
        
        duration_stats = list(recordings_collection.aggregate(pipeline))
        
        if duration_stats:
            stats_data = duration_stats[0]
            total_duration = int(stats_data.get("total_duration", 0))
            avg_duration = int(stats_data.get("avg_duration", 0))
            latest = stats_data.get("latest")
            oldest = stats_data.get("oldest")
        else:
            total_duration = 0
            avg_duration = 0
            latest = None
            oldest = None
        
        stats = {
            "total_recordings": total_recordings,
            "total_batches": total_batches,
            "recordings_with_batch": recordings_with_batch,
            "recordings_without_batch": recordings_without_batch,
            "total_duration_seconds": total_duration,
            "total_duration_hms": _hms(total_duration),
            "average_duration_seconds": avg_duration,
            "average_duration_hms": _hms(avg_duration),
            "latest_recording": latest,
            "oldest_recording": oldest
        }
        
        logger.info(f"[Stats] Generated recording statistics: {total_recordings} recordings, {total_batches} batches")
        
        return JSONResponse({
            "success": True,
            "stats": stats
        }, status_code=200)
        
    except Exception as e:
        logger.error(f"[Stats] Error generating statistics: {e}")
        return JSONResponse({
            "success": False,
            "error": str(e)
        }, status_code=500)


# ---------------------------x------------------------x-----------------------------



# --- API: List available SIP trunks ---
@app.get("/list-trunks")
async def list_trunks_endpoint():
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
    try:
        # Import the list_trunks function from route.py
        from route import list_trunks
        
        # Run the async function
        trunks = list_trunks()
        if asyncio.iscoroutine(trunks):
            trunks = await trunks
        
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
        
        return JSONResponse({
            "success": True,
            "trunks": trunk_list
        }, status_code=200)
        
    except Exception as e:
        logger.error(f"Error in list-trunks endpoint: {e}")
        return JSONResponse({
            "success": False,
            "error": str(e)
        }, status_code=500)

# --- Config Helper ---
CONFIG_PATH = "assistant_config.json"
DEFAULT_CONFIG = {
            "voice": "hi-IN-Chirp3-HD-Despina",
            "language": "hi-IN",
            "speed": 0.95,
            "stability": 0.65,
            "similarity_boost": 0.75,
            "voice_id": "XopCoWNooN3d7LfWZyX5",
            "prompt": SYSTEM_PROMPT,
            "temperature": 0.2,
            "guardrails" : SYSTEM_GUARDRAILS
        }
# --- Helpers ---
def load_config():
    if not os.path.exists(CONFIG_PATH):
        print("Config file not found. Creating from defaults.")
        try:
            with open(CONFIG_PATH, "w", encoding="utf-8") as f:
                json.dump(DEFAULT_CONFIG, f, indent=2)
        except Exception as e:
            print(f"Error creating config file: {e}")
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
    with open(CONFIG_PATH, "w", encoding="utf-8") as f:
        json.dump(config, f, indent=2)

# --- API: Get Current Config ---
@app.get("/config")
def get_config():
    return load_config()

# --- API: Update Config (Deploy to All Rooms) ---
@app.post("/config")
async def update_config(request: Request):
    config_update = await request.json()
    current_config = load_config()

    # Update only the keys present in the incoming request
    for key, value in config_update.items():
        current_config[key] = value
    save_config(current_config)
    return {"status": "updated", "new_config": current_config}

# --- API: Call Route - Make outbound call ---
# @app.post("/call-route")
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
#         # Since the API runs in a separate thread, we can safely use asyncio.run()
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
    batch_id: Optional[str] = None 

RunContext_T = RunContext[UserData]

# ----------------- STT Setup -----------------
# Create STT factory function - each agent gets its own STT instance
# This prevents "Session is closed" errors from Deepgram STT
def create_stt():
    """Create a new STT instance for each agent session"""
    return STT(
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
        
        # Create a new STT instance for this agent (fixes "Session is closed" error)
        # Each agent session needs its own STT instance to avoid aiohttp session conflicts
        stt_instance = create_stt()
        
        super().__init__(
            instructions=instructions,
            # stt=stt_instance,
            # llm=google.LLM(model="gemini-2.5-flash", temperature=config.get("temperature", 0.8)),
            llm=openai.realtime.RealtimeModel(modalities=["text"]),
            tts=elevenlabs.TTS(
                api_key=ELEVENLABS_API_KEY,
                model="eleven_multilingual_v2",
                voice_id=config.get("voice_id") or ELEVENLABS_VOICE_ID,
                voice_settings=elevenlabs.VoiceSettings(
                    stability=config.get("stability", 0.65),
                    similarity_boost=config.get("similarity_boost", 0.75),
                    speed=config.get("speed", 0.95),
                ),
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

        # Give STT a moment to initialize (prevents "Session is closed" errors)
        # This allows Deepgram STT WebSocket connection to establish before we use it
        await asyncio.sleep(0.5)  # Reduced delay for faster response
        logger.info("STT initialization delay completed")

        # For SIP calls, wait for the call to be answered before greeting
        sip_attrs = self.session.userdata.sip_attrs or {}
        is_sip_call = bool(sip_attrs.get("sip.callID"))
        
        if is_sip_call:
            logger.info("SIP call detected, waiting for call to be answered before greeting...")
            # Wait for call to be answered (use event or check status)
            # Reduced timeout to 15 seconds for faster response
            call_answered = await self._wait_for_sip_call_answered(timeout=15.0)
            if call_answered:
                logger.info("✅ SIP call answered, proceeding with greeting")
                # Small delay to ensure audio connection is fully established
                await asyncio.sleep(0.3)
            else:
                logger.warning("⚠️ SIP call not answered within timeout, greeting anyway")
                # Still wait a bit for audio to establish
                await asyncio.sleep(0.5)

        greet_default = "Hello, this is Krishna calling from One Finance.\nIs this a good time to talk?"
        greet = load_config().get("greeting", greet_default)
        
        try:
            await self.session.say(greet)
            chat_ctx.add_message(role="assistant", content=greet)
            await self.update_chat_ctx(chat_ctx)
            self.session.userdata.greeted = True  # Mark greeting as sent
            logger.info("Initial greeting sent successfully")
        except Exception as e:
            logger.error(f"Error sending greeting: {e}", exc_info=True)
            # Don't raise - allow session to continue even if greeting fails

    async def _wait_for_sip_call_answered(self, timeout: float = 15.0) -> bool:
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
        
        # Use event if available (set by entrypoint) - this is the most reliable method
        sip_call_answered = self.session.userdata.sip_call_answered
        if sip_call_answered:
            try:
                # Wait for the event with a shorter polling interval
                await asyncio.wait_for(sip_call_answered.wait(), timeout=timeout)
                logger.info("✅ SIP call answered event received - call is active")
                return True
            except asyncio.TimeoutError:
                logger.warning(f"Timeout waiting for SIP call answered event ({timeout}s)")
        
        # Fallback: Poll call status more aggressively
        import time
        start_time = time.time()
        poll_interval = 0.2  # Check every 200ms for faster detection
        while (time.time() - start_time) < timeout:
            sip_attrs = self.session.userdata.sip_attrs or {}
            call_status = sip_attrs.get("sip.callStatus", "").lower()
            
            if call_status in ["answered", "in-progress", "connected", "active"]:
                logger.info(f"✅ Call answered (status: {call_status})")
                return True
            
            # Also check if event was set (in case it was set between polls)
            if sip_call_answered and sip_call_answered.is_set():
                logger.info("✅ SIP call answered (event detected during polling)")
                return True
            
            await asyncio.sleep(poll_interval)
        
        logger.warning(f"⚠️ Timeout waiting for SIP call to be answered ({timeout}s)")
        # Even if timeout, check one more time
        sip_attrs = self.session.userdata.sip_attrs or {}
        call_status = sip_attrs.get("sip.callStatus", "").lower()
        if call_status in ["answered", "in-progress", "connected", "active"]:
            logger.info(f"✅ Call answered (final check: {call_status})")
            return True
        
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

        # FIX #3: Validate batch_id flow - extract from room metadata and store in session
        batch_id = None
        try:
            if ctx.room.metadata:
                import json
                room_meta = json.loads(ctx.room.metadata)
                batch_id = room_meta.get("batch_id")
                if batch_id:
                    logger.info(f"[Batch] ✅ Extracted batch_id from room metadata: {batch_id}")
                else:
                    logger.warning(f"[Batch] ⚠️  Room metadata exists but batch_id is missing. Metadata: {ctx.room.metadata}")
            else:
                logger.warning(f"[Batch] ⚠️  No room metadata available - batch_id will be None")
        except Exception as e:
            logger.error(f"[Batch] ❌ Could not extract batch_id from room metadata: {e}. Metadata was: {ctx.room.metadata}")

        # Load correct config (playground or saved)
        config = get_config_for_room(ctx.room.name)
        
        session = AgentSession[UserData](userdata=UserData(ctx=ctx))
        session.userdata.started_at_dt = _utcnow()
        session.userdata.started_at = _utc_iso(session.userdata.started_at_dt)
        session.userdata.batch_id = batch_id  # Store batch_id in session for use in save_session_to_mongo()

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
                    # Subscribe to the audio track to ensure we can hear the caller
                    # Use asyncio.create_task to handle async operation in sync handler
                    async def subscribe_track():
                        try:
                            await publication.set_subscribed(True)
                            track = await publication.track
                            if track:
                                logger.info("✅ Subscribed to SIP participant audio track")
                        except Exception as e:
                            logger.warning(f"Could not subscribe to audio track: {e}")
                    
                    # Schedule the async subscription
                    try:
                        loop = asyncio.get_event_loop()
                        loop.create_task(subscribe_track())
                    except Exception as e:
                        logger.warning(f"Could not schedule track subscription: {e}")
        
        # Also check when tracks are subscribed (more reliable indicator)
        @ctx.room.on("track_subscribed")
        def on_track_subscribed(track: rtc.Track, publication: rtc.RemoteTrackPublication, participant: rtc.RemoteParticipant):
            if participant.kind == rtc.ParticipantKind.PARTICIPANT_KIND_SIP:
                if track.kind == rtc.TrackKind.KIND_AUDIO:
                    if sip_call_answered and not sip_call_answered.is_set():
                        logger.info("✅ SIP participant audio track subscribed - call is answered")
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
                # Pass session.userdata.batch_id explicitly to ensure it's used
                # save_session_to_mongo will use this as fallback if param is None
                inserted_id = save_session_to_mongo(session, ctx.room.name, session.userdata.batch_id)
                if inserted_id:
                    logger.info(f"✅ Saved session to MongoDB, _id: {inserted_id}, batch_id: {session.userdata.batch_id}")
                else:
                    logger.error(f"❌ Failed to save session to MongoDB (inserted_id is None)")
            except Exception as e:
                logger.error(f"❌ Failed to save session to MongoDB: {e}")

        ctx.add_shutdown_callback(shutdown_hook)

        # Ensure we subscribe to all audio tracks from SIP participants
        # This ensures we can hear the caller and they can hear us
        async def ensure_audio_subscription():
            """Ensure we're subscribed to SIP participant audio tracks"""
            try:
                for participant in ctx.room.remote_participants.values():
                    if participant.kind == rtc.ParticipantKind.PARTICIPANT_KIND_SIP:
                        for publication in participant.track_publications.values():
                            if publication.kind == rtc.TrackKind.KIND_AUDIO:
                                if not publication.is_subscribed:
                                    try:
                                        await publication.set_subscribed(True)
                                        logger.info(f"✅ Subscribed to audio track from SIP participant {participant.identity}")
                                    except Exception as e:
                                        logger.warning(f"Could not subscribe to audio track: {e}")
            except Exception as e:
                logger.warning(f"Error ensuring audio subscription: {e}")
        
        # Start the session
        await session.start(agent=AcmevoiceAgent(config = config), room=ctx.room)
        
        # Ensure audio subscription after session starts
        await ensure_audio_subscription()
        
        # Removed session.generate_reply to avoid duplicate greeting
        logger.info("✅ Session started, waiting for user interaction")
        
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

    def run_api():
        """
        Start the FastAPI app on a browser-safe HTTP port.
        Note: Chrome/Edge block port 5061 as an 'unsafe' port, which causes
        net::ERR_UNSAFE_PORT when calling /call-route from the frontend.
        Default port is 8000 (browser-safe). Override with FLASK_PORT env var.
        """
        # Default to 8000 (browser-safe port) instead of 5061 (blocked by browsers)
        port = int(os.getenv("FLASK_PORT", 8000))
        logger.info(f"Starting FastAPI server on port {port} (FLASK_PORT env: {os.getenv('FLASK_PORT', 'not set, using default 8000')})")
        try:
            import uvicorn
            uvicorn.run(app, host="0.0.0.0", port=port)
        except ImportError:
            logger.error("uvicorn is required to run the FastAPI server.")
            raise

    threading.Thread(target=run_api, daemon=True).start()

    room_name = os.getenv("ROOM_NAME", "common-acmevoice-room")
    agent_identity = os.getenv("AGENT_IDENTITY", f"common-acmevoice-{uuid.uuid4().hex[:8]}")

    cli.run_app(
        WorkerOptions(
            entrypoint_fnc=entrypoint,
            agent_name="twilio-out"
        )
    )