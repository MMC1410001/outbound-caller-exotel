#route.py
import asyncio
import os
import socket
from dotenv import load_dotenv
from livekit import api
import uuid
from aiohttp import ClientConnectorDNSError
from livekit.api.agent_dispatch_service import CreateAgentDispatchRequest
from typing import List

load_dotenv()


def check_dns_resolution(hostname: str, max_retries: int = 3, timeout: float = 5.0) -> bool:
    """
    Check if DNS resolution works for the given hostname with retries
    
    Args:
        hostname: Hostname to check
        max_retries: Number of retry attempts
        timeout: Timeout per attempt in seconds
    
    Returns:
        True if DNS resolution succeeds, False otherwise
    """
    # Clean hostname
    hostname = hostname.replace("wss://", "").replace("ws://", "").replace("https://", "").replace("http://", "")
    if ":" in hostname:
        hostname = hostname.split(":")[0]
    
    for attempt in range(max_retries):
        try:
            # Use getaddrinfo for better compatibility (supports both IPv4 and IPv6)
            socket.getaddrinfo(hostname, None, socket.AF_UNSPEC)
            return True
        except socket.gaierror as e:
            if attempt < max_retries - 1:
                print(f"   DNS resolution attempt {attempt + 1}/{max_retries} failed: {e}")
                import time
                time.sleep(1)  # Brief delay before retry
            else:
                print(f"   DNS resolution failed after {max_retries} attempts: {e}")
                return False
        except Exception as e:
            print(f"   Unexpected error during DNS resolution: {e}")
            return False
    
    return False


async def make_api_call_with_retry(func, max_retries=5, delay=2):
    """
    Make an API call with retry logic for DNS and network errors
    
    Args:
        func: Async function to call
        max_retries: Maximum number of retry attempts (default: 5 for DNS issues)
        delay: Initial delay between retries in seconds (default: 2)
    """
    last_error = None
    for attempt in range(max_retries):
        try:
            return await func()
        except ClientConnectorDNSError as e:
            last_error = e
            if attempt < max_retries - 1:
                wait_time = delay * (2 ** attempt)  # Exponential backoff
                print(f"⚠️  DNS/Network error (attempt {attempt + 1}/{max_retries})")
                print(f"   Error: {str(e)[:100]}...")
                print(f"   Retrying in {wait_time} seconds...")
                await asyncio.sleep(wait_time)
            else:
                print(f"❌ Failed after {max_retries} attempts")
                raise
        except Exception as e:
            # For non-DNS errors, don't retry (unless it's a network timeout)
            if "timeout" in str(e).lower() or "connection" in str(e).lower():
                if attempt < max_retries - 1:
                    wait_time = delay * (2 ** attempt)
                    print(f"⚠️  Network timeout/connection error (attempt {attempt + 1}/{max_retries})")
                    print(f"   Retrying in {wait_time} seconds...")
                    await asyncio.sleep(wait_time)
                    continue
            raise
    raise last_error


# async def make_outbound_call(phone_number: str, sip_trunk_id: str = None):
async def make_outbound_call(phone_number: str, sip_trunk_id: str = None, batch_id: str = None):
    """
    Make an outbound SIP call using LiveKit
    
    Args:
        phone_number: Phone number in E.164 format (e.g., +91 90000 00000)
        sip_trunk_id: SIP trunk ID (optional, will use SIP_TRUNK_ID from .env if not provided)
        batch_id: Batch ID to link this call to a batch (optional)
    """
    livekit_url = os.getenv("LIVEKIT_URL")
    api_key = os.getenv("LIVEKIT_API_KEY")
    api_secret = os.getenv("LIVEKIT_API_SECRET")
    
    # Get trunk ID from parameter or environment
    if not sip_trunk_id:
        sip_trunk_id = os.getenv("SIP_TRUNK_ID")
    
    # Validate required variables
    if not livekit_url or not api_key or not api_secret:
        print("=" * 60)
        print("❌ MISSING ENVIRONMENT VARIABLES")
        print("=" * 60)
        print("Required variables:")
        if not livekit_url:
            print("  ❌ LIVEKIT_URL")
        if not api_key:
            print("  ❌ LIVEKIT_API_KEY")
        if not api_secret:
            print("  ❌ LIVEKIT_API_SECRET")
        print("\nAdd these to your .env file")
        print("=" * 60)
        return None
    
    if not sip_trunk_id:
        print("=" * 60)
        print("❌ NO SIP TRUNK ID PROVIDED")
        print("=" * 60)
        print("Please set SIP_TRUNK_ID in your .env file")
        print("\nHow to find your trunk ID:")
        print("1. Go to LiveKit Cloud Dashboard")
        print("2. Navigate to Settings → SIP")
        print("3. Copy the trunk ID (looks like: ST_xxxxxxxxxxxxx)")
        print("4. Add to .env file:")
        print('   SIP_TRUNK_ID="ST_xxxxxxxxxxxxx"')
        print("=" * 60)
        return None
    
    print("=" * 60)
    print("📞 INITIATING OUTBOUND CALL")
    print("=" * 60)
    print(f"Phone Number:    {phone_number}")
    print(f"SIP Trunk ID:    {sip_trunk_id}")
    print(f"LiveKit URL:     {livekit_url}")
    print("=" * 60)
    
    # Check DNS (with retries)
    print("\n🔍 Checking DNS resolution...")
    dns_ok = check_dns_resolution(livekit_url, max_retries=3)
    if not dns_ok:
        print("=" * 60)
        print("❌ DNS RESOLUTION FAILED")
        print("=" * 60)
        print(f"Cannot resolve hostname: {livekit_url}")
        print("\nTroubleshooting steps:")
        print("1. Check your internet connection")
        print("2. Verify LIVEKIT_URL is correct in your .env file")
        print(f"   Current URL: {livekit_url}")
        print("3. Try flushing DNS cache:")
        print("   Windows: ipconfig /flushdns")
        print("   Then restart your terminal/IDE")
        print("4. Check if you can access the URL in a browser:")
        hostname = livekit_url.replace("wss://", "").replace("ws://", "").replace("https://", "").replace("http://", "")
        if ":" in hostname:
            hostname = hostname.split(":")[0]
        print(f"   https://{hostname}")
        print("5. If using a VPN/proxy, try disabling it temporarily")
        print("6. Try using a different DNS server (e.g., 203.0.113.10)")
        print("=" * 60)
        print("\n⚠️  Continuing anyway - API call will retry with its own logic...")
        print("   (DNS might resolve by the time the API call is made)")
    else:
        print("✅ DNS resolution successful")
    
    # Initialize API client
    client = api.LiveKitAPI(
        url=livekit_url,
        api_key=api_key,
        api_secret=api_secret,
    )

    try:
        # Validate phone number format
        if not phone_number.startswith("+"):
            print(f"\n⚠️  Warning: Converting {phone_number} to +{phone_number}")
            phone_number = f"+{phone_number}"
        
        # Create unique room name
        room_name = f"call_{phone_number.replace('+', '')}_{uuid.uuid4().hex[:8]}"
        print(f"\n📋 Room name: {room_name}")
        # Prepare room metadata with batch_id (if provided)
        import json
        room_metadata = json.dumps({
            "batch_id": batch_id,
            "phone_number": phone_number
        }) if batch_id else None

        if batch_id:
            print(f"📦 Batch ID: {batch_id}")

        # Step 1: Dispatch agent to the room
        print("\n📡 Step 1/2: Dispatching agent to room...")
        try:
            await make_api_call_with_retry(
                lambda: client.agent_dispatch.create_dispatch(
                    CreateAgentDispatchRequest(
                        agent_name="twilio-out",  # Must match your agent worker name
                        room=room_name,
                        metadata=room_metadata or phone_number
                        # metadata=phone_number
                    )
                ),
                max_retries=5,  # Increased retries for DNS issues
                delay=2
            )
            print("   ✅ Agent dispatched successfully")
            # Give agent time to connect and initialize
            # Reduced delay for faster call initiation
            await asyncio.sleep(1.0)
        except ClientConnectorDNSError as e:
            print("=" * 60)
            print("❌ DNS ERROR - CANNOT CONNECT TO LIVEKIT")
            print("=" * 60)
            print(f"Error: {e}")
            print("\nThis is a DNS/network connectivity issue.")
            print("\nTroubleshooting:")
            print("1. Check your internet connection")
            print("2. Verify LIVEKIT_URL in your .env file:")
            print(f"   Current: {livekit_url}")
            print("3. Try flushing DNS cache (Windows):")
            print("   ipconfig /flushdns")
            print("   Then restart your terminal/IDE")
            print("4. Check if agent worker can connect to LiveKit:")
            print("   - Look for 'registered worker' in agent logs")
            print("   - If you see DNS errors in worker logs, fix DNS first")
            print("5. Try using a different DNS server (203.0.113.10)")
            print("6. Check firewall/proxy settings")
            print("=" * 60)
            return None
        except Exception as e:
            print("=" * 60)
            print("❌ FAILED TO DISPATCH AGENT")
            print("=" * 60)
            print(f"Error: {e}")
            print("\nTroubleshooting:")
            print("1. Make sure your agent worker is running:")
            print("   python minimal_assistant.py dev")
            print("2. Check agent worker logs for errors")
            print("3. Verify agent_name='twilio-out' matches your worker")
            print("4. If you see DNS errors in worker logs, fix DNS first")
            print("=" * 60)
            return None

        # Step 2: Create SIP participant (make the call)
        print("\n📞 Step 2/2: Creating SIP participant...")
        request = api.CreateSIPParticipantRequest(
            sip_trunk_id=sip_trunk_id,
            sip_call_to=phone_number,
            room_name=room_name,
            participant_identity="sip-caller",
            participant_name="AI Voice Assistant",
            play_ringtone=True,
            dtmf="",
        )
        
        participant = await make_api_call_with_retry(
            lambda: client.sip.create_sip_participant(request),
            max_retries=5,  # Increased retries for DNS issues
            delay=2
        )
        
        print("\n" + "=" * 60)
        print("✅ CALL INITIATED SUCCESSFULLY!")
        print("=" * 60)
        print(f"📞 SIP Call ID:         {participant.sip_call_id}")
        print(f"👤 Participant ID:      {participant.participant_id}")
        print(f"🔖 Identity:            {participant.participant_identity}")
        print(f"🏠 Room Name:           {participant.room_name}")
        print("=" * 60)
        print("\n📱 Phone should be ringing now...")
        print("🤖 Answer to talk to the AI agent!")
        print("=" * 60)
        
        return participant
        
    except Exception as e:
        print("\n" + "=" * 60)
        print("❌ CALL FAILED")
        print("=" * 60)
        print(f"Error: {e}")
        print("\nTroubleshooting:")
        print("1. Verify SIP trunk exists in LiveKit dashboard")
        print(f"   Current trunk ID: {sip_trunk_id}")
        print("2. Check trunk configuration:")
        print("   - Outbound address should be set")
        print("   - Authentication configured")
        print("3. Verify phone number format")
        print(f"   Current: {phone_number}")
        print("4. Check if trunk has a caller ID (From number) configured")
        print("5. View full error above for specific details")
        print("=" * 60)
        
        import traceback
        traceback.print_exc()
        return None
    
    finally:
        await client.aclose()


async def make_multiple_outbound_calls(
    phone_numbers: List[str], 
    sip_trunk_id: str = None,
    max_concurrent: int = 5,
    delay_between_batches: float = 0.5,
    batch_id: str = None
):
    """
    Make multiple outbound SIP calls concurrently with rate limiting
    
    Args:
        phone_numbers: List of phone numbers in E.164 format (e.g., ["+91 90000 00000", "+91 90000 00000"])
        sip_trunk_id: SIP trunk ID (optional, will use SIP_TRUNK_ID from .env if not provided)
        max_concurrent: Maximum number of concurrent calls (default: 5)
        delay_between_batches: Delay between batches in seconds (default: 0.5)
        batch_id: Batch ID to link calls to a batch (optional)
    
    Returns:
        List of results, each containing:
        {
            "phone_number": str,
            "success": bool,
            "participant": Optional[participant object],
            "error": Optional[str]
        }
    """
    results = []
    
    # Process phone numbers in batches to control concurrency
    for i in range(0, len(phone_numbers), max_concurrent):
        batch = phone_numbers[i:i + max_concurrent]
        batch_num = (i // max_concurrent) + 1
        total_batches = (len(phone_numbers) + max_concurrent - 1) // max_concurrent
        
        print(f"\n{'=' * 60}")
        print(f"📞 Processing Batch {batch_num}/{total_batches} ({len(batch)} calls)")
        print(f"{'=' * 60}")
        
        # Create tasks for concurrent execution
        tasks = []
        for phone_number in batch:
            task = asyncio.create_task(
                _make_call_with_error_handling(phone_number, sip_trunk_id, batch_id)
            )
            tasks.append(task)
        
        # Wait for all tasks in this batch to complete concurrently
        # Use as_completed to process results as they finish (better for real-time feedback)
        batch_results = []
        for coro in asyncio.as_completed(tasks):
            # as_completed returns coroutines that yield the result directly
            try:
                result = await coro
                # The result already contains phone_number from _make_call_with_error_handling
                phone_number = result.get("phone_number", "unknown")
                
                batch_results.append(result)
                results.append(result)
                status = "✅" if result.get("success") else "❌"
                print(f"  {status} {phone_number}: {'Success' if result.get('success') else result.get('error', 'Failed')}")
            except Exception as e:
                # If exception occurs, create error result
                error_result = {
                    "phone_number": "unknown",
                    "success": False,
                    "participant": None,
                    "error": str(e)
                }
                batch_results.append(error_result)
                results.append(error_result)
                print(f"  ❌ unknown: {str(e)}")
        
        # Print batch summary
        successful = sum(1 for r in batch_results if r.get("success"))
        failed = len(batch_results) - successful
        print(f"\n✅ Batch {batch_num} Complete: {successful} succeeded, {failed} failed")
        
        # Add delay between batches (except for the last batch)
        if i + max_concurrent < len(phone_numbers):
            await asyncio.sleep(delay_between_batches)
    
    # Print final summary
    total_successful = sum(1 for r in results if r.get("success"))
    total_failed = len(results) - total_successful
    print(f"\n{'=' * 60}")
    print(f"📊 FINAL SUMMARY")
    print(f"{'=' * 60}")
    print(f"Total Calls:     {len(results)}")
    print(f"✅ Successful:   {total_successful}")
    print(f"❌ Failed:       {total_failed}")
    print(f"{'=' * 60}\n")
    
    return results


# async def _make_call_with_error_handling(phone_number: str, sip_trunk_id: str = None):
async def _make_call_with_error_handling(phone_number: str, sip_trunk_id: str = None, batch_id: str = None):
    """
    Wrapper function to make a call and return structured result with error handling
    """
    try:
        # participant = await make_outbound_call(phone_number, sip_trunk_id)
        participant = await make_outbound_call(phone_number, sip_trunk_id, batch_id)
        if participant:
            return {
                "phone_number": phone_number,
                "success": True,
                "participant": {
                    "sip_call_id": participant.sip_call_id,
                    "participant_id": participant.participant_id,
                    "participant_identity": participant.participant_identity,
                    "room_name": participant.room_name
                },
                "error": None
            }
        else:
            return {
                "phone_number": phone_number,
                "success": False,
                "participant": None,
                "error": "Call initiation returned None (check logs for details)"
            }
    except Exception as e:
        return {
            "phone_number": phone_number,
            "success": False,
            "participant": None,
            "error": str(e)
        }


async def list_trunks():
    """
    List available SIP trunks (used by frontend /list-trunks endpoint).
    Returns an empty list on failure so the API can respond gracefully.
    """
    livekit_url = os.getenv("LIVEKIT_URL")
    api_key = os.getenv("LIVEKIT_API_KEY")
    api_secret = os.getenv("LIVEKIT_API_SECRET")

    if not livekit_url or not api_key or not api_secret:
        print("❌ Missing LIVEKIT_URL / LIVEKIT_API_KEY / LIVEKIT_API_SECRET")
        return []

    # DNS precheck (non-fatal)
    print("\n🔍 Checking DNS for LiveKit URL before listing trunks...")
    if not check_dns_resolution(livekit_url, max_retries=3):
        print("⚠️ DNS check failed; continuing with API retry logic.")

    client = api.LiveKitAPI(
        url=livekit_url,
        api_key=api_key,
        api_secret=api_secret,
    )

    try:
        trunks = await make_api_call_with_retry(
            lambda: client.sip.list_sip_trunk(),
            max_retries=5,
            delay=2,
        )

        print(f"✅ Retrieved {len(trunks)} trunks")
        for t in trunks:
            caller_id = None
            if hasattr(t, "outbound_number") and t.outbound_number:
                caller_id = t.outbound_number[0] if isinstance(t.outbound_number, list) else t.outbound_number
            elif hasattr(t, "numbers") and t.numbers:
                caller_id = t.numbers[0] if isinstance(t.numbers, list) else t.numbers

            print(
                f" - {t.name} ({t.sip_trunk_id}) | outbound: {t.outbound_address} | caller_id: {caller_id}"
            )

        return trunks
    except Exception as e:
        print(f"❌ list_trunks failed: {e}")
        import traceback
        traceback.print_exc()
        return []
    finally:
        await client.aclose()


async def get_trunk_info(sip_trunk_id: str = None):
    """
    Get information about a specific SIP trunk
    Useful for debugging
    """
    if not sip_trunk_id:
        sip_trunk_id = os.getenv("SIP_TRUNK_ID")
    
    if not sip_trunk_id:
        print("❌ No trunk ID provided")
        return None
    
    livekit_url = os.getenv("LIVEKIT_URL")
    client = api.LiveKitAPI(
        url=livekit_url,
        api_key=os.getenv("LIVEKIT_API_KEY"),
        api_secret=os.getenv("LIVEKIT_API_SECRET"),
    )
    
    try:
        print(f"🔍 Getting info for trunk: {sip_trunk_id}")
        # Note: There might not be a direct "get trunk by ID" method
        # You may need to list all and filter, or use the dashboard
        print("ℹ️  To view trunk details:")
        print("   1. Go to LiveKit Cloud Dashboard")
        print("   2. Settings → SIP")
        print(f"   3. Find trunk: {sip_trunk_id}")
        return None
    finally:
        await client.aclose()


async def main():
    """Main function for testing"""
    import sys
    
    if len(sys.argv) > 1:
        if sys.argv[1] == "info":
            await get_trunk_info()
            return
        else:
            phone_number = sys.argv[1]
    else:
        phone_number = "+91 90000 00000"
    
    # Optional: override trunk ID from command line
    sip_trunk_id = sys.argv[2] if len(sys.argv) > 2 else None
    
    participant = await make_outbound_call(phone_number, sip_trunk_id)
    
    if participant:
        print("\n✅ Call test completed successfully!")
    else:
        print("\n❌ Call test failed!")


if __name__ == "__main__":
    asyncio.run(main())