"""siphon-sip call script for the demo: answer into the bot, and hang up when the bot ends the call.

The bot ends a call by ending its pipeline: the serializer sends ``stop``, the engine closes the
bridge and reports ``server_stopped``, and this script answers that with a BYE.
"""

import os

from siphon import b2bua, log, proxy, rtpengine

BOT_WS_URI = os.environ.get("BOT_WS_URI", "ws://127.0.0.1:9001/stream?call={call_id}")


@proxy.on_request("OPTIONS")
def health(request):
    request.reply(200, "OK")


@b2bua.on_invite
async def answer_into_the_bot(call):
    try:
        answer_sdp = await rtpengine.answer_local(call, profile="demo", ws_uri=BOT_WS_URI)
    except RuntimeError as error:
        log.error(f"[{call.call_id}] answer_local failed: {error}")
        call.reject(503, "Service Unavailable")
        return
    if answer_sdp is None:
        return
    call.answer(200, "OK", body=answer_sdp, content_type="application/sdp")
    log.info(f"[{call.call_id}] answered, audio bridged to the bot")


@rtpengine.on_ws_bridge_ended
async def bridge_ended(call_id, from_tag, stream_id, reason):
    log.info(f"[{call_id}] bot bridge ended: {reason}")
    if reason == "server_stopped":
        ended = b2bua.terminate(call_id, "Normal Clearing")
        log.info(f"[{call_id}] the bot ended the call, BYE sent: {ended}")


@b2bua.on_bye
async def on_bye(call, initiator):
    log.info(f"[{call.call_id}] ended by {initiator.side}")
