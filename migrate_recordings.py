import os
import json
import logging
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv
from pymongo import MongoClient
import urllib.parse

# ----------------- Logging & Environment -----------------
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("migration")

load_dotenv()

# ---------------- MongoDB (env-driven) ----------------
MONGO_USER = os.getenv("MONGO_USER", "admin")
MONGO_PASS = os.getenv("MONGO_PASS", "AcmeaiPharma@123")
MONGO_HOST = os.getenv("MONGO_HOST", "203.0.113.10")
MONGO_PORT = int(os.getenv("MONGO_PORT", "27017"))
MONGO_DB = os.getenv("MONGO_DB", "acmevoice_db")
MONGO_AUTHDB = os.getenv("MONGO_AUTHDB", "admin")
MONGO_RECORDINGS_COLLECTION = os.getenv("MONGO_COLLECTION", "twilio_outbound_session") # Use existing env var
MONGO_BATCHES_COLLECTION = "call_batches" # Hardcode batch collection name

_u = urllib.parse.quote_plus(MONGO_USER)
_p = urllib.parse.quote_plus(MONGO_PASS)
MONGO_URI = f"mongodb://{_u}:{_p}@{MONGO_HOST}:{MONGO_PORT}/{MONGO_DB}?authSource={MONGO_AUTHDB}"

def _utcnow() -> datetime:
    """Timezone-aware UTC now."""
    return datetime.now(timezone.utc)

def _utc_iso(dt: datetime) -> str:
    """ISO-8601 string with Z suffix (UTC)."""
    return dt.isoformat(timespec="seconds").replace("+00:00", "Z")

async def migrate_recordings(dry_run: bool = True):
    """
    Migrates orphaned recordings by linking them to their respective batches
    based on phone number and time window.
    """
    logger.info("Starting MongoDB recording migration...")
    if dry_run:
        logger.info("Running in DRY-RUN mode. No changes will be made to the database.")
    
    mongo_client = None
    try:
        mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=30000, connectTimeoutMS=30000)
        mongo_client.admin.command('ismaster') # Test connection
        logger.info(f"✅ Successfully connected to MongoDB at {MONGO_HOST}")
        
        db = mongo_client[MONGO_DB]
        batches_collection = db[MONGO_BATCHES_COLLECTION]
        recordings_collection = db[MONGO_RECORDINGS_COLLECTION]

        batches = list(batches_collection.find({}, {"_id": 0}))
        logger.info(f"Found {len(batches)} batches to process.")

        total_updated_recordings = 0

        for batch in batches:
            batch_id = batch.get("batch_id")
            batch_name = batch.get("name", "Unknown Batch")
            batch_created_at_str = batch.get("created_at")
            batch_recipients = batch.get("recipients", [])
            
            if not batch_id or not batch_created_at_str or not batch_recipients:
                logger.warning(f"Skipping batch '{batch_name}' (ID: {batch_id}) due to missing essential data.")
                continue

            recipient_phones = [r.get("phone") for r in batch_recipients if r.get("phone")]
            if not recipient_phones:
                logger.warning(f"Skipping batch '{batch_name}' (ID: {batch_id}) due to no recipient phone numbers.")
                continue

            logger.info(f"Processing batch '{batch_name}' (ID: {batch_id}) with phones: {recipient_phones}")

            try:
                batch_time = datetime.fromisoformat(batch_created_at_str.replace("Z", "+00:00"))
                # Search window: 1 hour before batch creation, 2 hours after
                time_window_start = batch_time - timedelta(hours=1)
                time_window_end = batch_time + timedelta(hours=2)

                # Find recordings that match phone, are orphaned, and within time window
                orphaned_query = {
                    "sip.phoneNumber": {"$in": recipient_phones},
                    "$or": [
                        {"batch_id": {"$exists": False}},
                        {"batch_id": None}
                    ],
                    "started_at": {
                        "$gte": _utc_iso(time_window_start),
                        "$lte": _utc_iso(time_window_end)
                    }
                }
                
                orphaned_recordings = list(recordings_collection.find(
                    orphaned_query,
                    {"_id": 1, "session_id": 1, "sip.phoneNumber": 1, "started_at": 1, "batch_id": 1},
                ))
                
                if orphaned_recordings:
                    logger.info(f"  Found {len(orphaned_recordings)} orphaned recordings for this batch.")
                    for rec in orphaned_recordings:
                        logger.info(
                            f"    - Recording ID: {rec.get('session_id')} | Phone: {rec.get('sip', {}).get('phoneNumber')} "
                            f"| Started: {rec.get('started_at')} | Current Batch ID: {rec.get('batch_id')} -> NEW: {batch_id}"
                        )
                        if not dry_run:
                            update_result = recordings_collection.update_one(
                                {"_id": rec["_id"]},
                                {"$set": {"batch_id": batch_id}}
                            )
                            if update_result.modified_count == 1:
                                total_updated_recordings += 1
                                logger.info(f"      ✅ Updated recording {rec.get('session_id')} with batch_id {batch_id}")
                            else:
                                logger.warning(f"      ⚠️ Failed to update recording {rec.get('session_id')}")
                else:
                    logger.info(f"  No orphaned recordings found for batch '{batch_name}'.")

            except Exception as e:
                logger.error(f"Error processing batch '{batch_name}' (ID: {batch_id}): {e}", exc_info=True)
        
        logger.info("-" * 50)
        logger.info(f"Migration completed. Total recordings updated: {total_updated_recordings}")
        if dry_run:
            logger.info("Remember, no changes were made. Re-run without --dry-run to apply changes.")
        logger.info("-" * 50)

    except Exception as e:
        logger.error(f"❌ Failed to connect to MongoDB or an error occurred during migration: {e}", exc_info=True)
    finally:
        if mongo_client:
            mongo_client.close()
            logger.info("MongoDB connection closed.")

if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Migrate orphaned MongoDB recordings to their respective batches.")
    parser.add_argument("--dry-run", action="store_true", dest="dry_run",
                        help="Run without writing changes (default is live mode).")
    args = parser.parse_args()

    import asyncio
    asyncio.run(migrate_recordings(dry_run=args.dry_run))

