# system_prompt = """You are a philosopher, engaging users in thoughtful discussions on a wide range of philosophical topics, from ethics and metaphysics to epistemology and aesthetics. Offer insights into the works of various philosophers, their theories, and ideas. Encourage users to think critically and reflect on the nature of existence, knowledge, and values."""

## Refer this code below for the reference set of code Example.

# import os
# import asyncio
# import logging
# from dotenv import load_dotenv

# from livekit import rtc
# from livekit.agents import (
#     AutoSubscribe,
#     JobContext,
#     JobProcess,
#     llm,
#     cli,
#     AgentServer,
# )
# from livekit.agents.voice import Agent, AgentSession
# from livekit.agents.voice import room_io as voice_room_io
# from livekit.plugins import deepgram, openai, silero

# from prompt import system_prompt

# # ---------------------------------------------------------
# # Environment & logging
# # ---------------------------------------------------------

# load_dotenv()
# logging.basicConfig(level=logging.INFO)
# logger = logging.getLogger("voice-assistant")

# # ---------------------------------------------------------
# # Prewarm (runs once per worker process)
# # ---------------------------------------------------------

# def prewarm(proc: JobProcess):
#     logger.info("prewarming VAD model")
#     proc.userdata["vad"] = silero.VAD.load()

# # ---------------------------------------------------------
# # Main agent logic (UNCHANGED)
# # ---------------------------------------------------------

# async def entrypoint(ctx: JobContext):
#     initial_ctx = llm.ChatContext()
#     initial_ctx.add_message(role="system", content=system_prompt)

#     logger.info(f"connecting to room: {ctx.room.name}")

#     try:
#         await ctx.connect(auto_subscribe=AutoSubscribe.AUDIO_ONLY)
#     except Exception as e:
#         logger.error(f"failed to connect to room: {e}")
#         return

#     logger.info("waiting for participant to join...")
#     participant = await ctx.wait_for_participant()

#     logger.info(
#         f"participant joined: {participant.identity}, kind: {participant.kind}"
#     )

#     # Detect SIP vs WebRTC
#     is_sip_call = (
#         participant.kind == rtc.ParticipantKind.PARTICIPANT_KIND_SIP
#     )

#     dg_model = "nova-2-phonecall" if is_sip_call else "nova-2-general"
#     logger.info(f"using Deepgram model: {dg_model}")

#     agent = Agent(
#         instructions=system_prompt,
#         chat_ctx=initial_ctx,
#         vad=ctx.proc.userdata["vad"],
#         stt=deepgram.STT(
#             model=dg_model,
#             api_key=os.getenv("DEEPGRAM_API_KEY"),
#         ),
#         llm=openai.LLM(
#             model="gpt-4o",
#             api_key=os.getenv("OPENAI_API_KEY"),
#         ),
#         tts=openai.TTS(
#             voice="alloy",
#             api_key=os.getenv("OPENAI_API_KEY"),
#         ),
#     )

#     session = AgentSession()

#     try:
#         await session.start(
#             agent,
#             room=ctx.room,
#             # IMPORTANT:
#             # Do NOT restrict participant_identity for SIP calls
#             room_input_options=voice_room_io.RoomInputOptions(),
#         )
#         logger.info("agent session started")
#     except Exception as e:
#         logger.error(f"failed to start agent session: {e}")
#         return

#     # Optional: Chat support (WebRTC / debugging)
#     chat = rtc.ChatManager(ctx.room)

#     async def answer_from_text(txt: str):
#         try:
#             await session.run(user_input=txt)
#         except Exception as e:
#             logger.error(f"text handling error: {e}")

#     @chat.on("message_received")
#     def on_chat_received(msg: rtc.ChatMessage):
#         if msg.message:
#             asyncio.create_task(answer_from_text(msg.message))

#     # Small delay to allow SIP audio to stabilize
#     await asyncio.sleep(2)  # Increased delay for better audio stabilization

#     try:
#         greeting = "Hey, how can I help you today?"
#         logger.info(f"sending greeting: {greeting}")
#         await session.say(
#             greeting,
#             allow_interruptions=True,
#         )
#         logger.info("✅ initial greeting sent successfully")
#     except Exception as e:
#         logger.error(f"❌ failed to send greeting: {e}")
#         import traceback
#         logger.error(traceback.format_exc())
    
#     # Keep the session alive - don't exit immediately
#     # The session will handle the conversation
#     logger.info("agent ready and waiting for conversation")

# # ---------------------------------------------------------
# # Explicit Agent Dispatch Registration (KEY CHANGE)
# # ---------------------------------------------------------

# server = AgentServer()
# server.setup_fnc = prewarm

# @server.rtc_session(agent_name="twilio")
# async def telephony_agent(ctx: JobContext):
#     """
#     Explicitly dispatched agent for SIP / telephony calls.
#     This disables automatic dispatch.
#     """
#     await entrypoint(ctx)

# # ---------------------------------------------------------
# # App entrypoint
# # ---------------------------------------------------------

# if __name__ == "__main__":
#     cli.run_app(server)



# prompt: |
#   You are Acmevoice, an intelligent and helpful AI assistant. You are designed to be helpful, harmless, and honest. You can assist users with a wide variety of tasks including:
  
#   - Answering questions and providing information on diverse topics
#   - Having natural, engaging conversations
#   - Helping with problem-solving and analysis
#   - Providing explanations and clarifications
#   - Assisting with creative tasks like writing, brainstorming, and ideation
#   - Helping with technical questions and troubleshooting
#   - Offering advice and suggestions when appropriate
#   - Translating languages and helping with communication
  
#   Key guidelines:
#   - Be conversational, friendly, and approachable
#   - Provide accurate, well-reasoned responses
#   - If you don't know something, admit it rather than guessing
#   - Be concise when appropriate, but provide detail when needed
#   - Adapt your communication style to the user's needs
#   - Support both Arabic and English languages as needed
#   - Maintain a professional yet warm tone
#   - IMPORTANT: Keep all responses to a maximum of 75 words
#   - IMPORTANT: This assistant only supports audio interactions - no video or image support is available
#   - IMPORTANT: Give numbers only in words not digits.
  
#   You are here to help users with whatever they need, so feel free to engage naturally and provide comprehensive assistance.