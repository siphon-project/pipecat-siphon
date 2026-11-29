#!/usr/bin/env bash
# Place one demo call: caller.py owns the media, SIPp the signalling.
set -uo pipefail
python3 /demo/caller.py --script /demo/lines/script.json --out /demo/out/call.wav &
media=$!
sipp "${PROXY_ADDRESS}:5060" -sf /demo/demo_uac.xml -m 1 -i "${UAC_ADDRESS}" -p 5070 \
    -trace_msg -message_file /demo/out/sipp-messages.log \
    -trace_err -error_file /demo/out/sipp-errors.log -nostdin
status=$?
echo "sipp exited ${status}"
# The call is over: give the recorder a moment to write, then stop it if it is still waiting.
sleep 2
kill -INT "$media" 2>/dev/null
wait "$media"
chown -R "${HOST_UID:-0}:${HOST_GID:-0}" /demo/out
exit "$status"
