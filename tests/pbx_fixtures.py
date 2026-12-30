"""Briefs and reports as siphon-pbx puts them on the wire.

The briefs are the bytes siphon-pbx-core's own `SessionBrief` serializer emitted (siphon-pbx
6117415, `crates/siphon-pbx-core/src/voice_sessions.rs`, through the route's flattened
`ServedBrief` with no `runtime`, which is what an endpoint bot is served), compiled in a scratch
project outside this repo. The reports are the bodies this package sends, each checked there to
deserialize with a verbatim copy of the route's private `Report` derive
(`crates/siphon-pbx-api/src/routes/voice.rs`), so neither side is our reading of ourselves.
"""

# An open conversation: no options to choose from.
BRIEF_OPEN = (
    b'{"call_id":"a84b4c76e66710@pc33.example.invalid",'
    b'"instructions":"Answer questions about opening hours.","options":[],'
    b'"deadline_secs":120}'
)

# A menu: one option with what it means, one whose `means` is empty and so omitted.
BRIEF_MENU = (
    b'{"call_id":"3848276298220188511@atlanta.example.invalid",'
    b'"instructions":"Ask what the caller needs and route them.",'
    b'"options":[{"option":"sales","means":"buying something new"},{"option":"support"}],'
    b'"deadline_secs":65535}'
)

# Quotes, a backslash, a newline and non-ASCII text, escaped as serde_json escapes them.
BRIEF_ESCAPED = (
    b'{"call_id":"c\\"1\\\\@example.invalid",'
    b'"instructions":"Say \\"hallo\\" first.\\nThen ask: wat kan ik v'
    b'oor u doen? \xc3\xa9\xf0\x9f\x98\x80",'
    b'"options":[],"deadline_secs":0}'
)

# With `context`, from siphon-pbx dc168e2's `CallContext`
# (`crates/siphon-pbx-core/src/call_context.rs`) inside the same `SessionBrief`.
# A bot set to `full`: every part, the caller presented.
BRIEF_CONTEXT_FULL = (
    b'{"call_id":"b2b-00000000000000a1@example.invalid",'
    b'"instructions":"Ask what the caller wants.","options":[],"deadline_secs":30,'
    b'"context":{"version":1,"organisation":{"id":"00000000-0000-4000-8000-00000000000a",'
    b'"external_ref":"CUST-0042","name":"Example Office","time_zone":"Europe/Amsterdam",'
    b'"locale":"nl"},"called":{"number":"+15550100",'
    b'"uri":"sip:+15550100@pbx.example.invalid;user=phone"},"caller":{"number":"+15550142",'
    b'"display_name":"Test Caller","privacy":"none"},"direction":"inbound",'
    b'"trunk":{"id":"22222222-2222-4222-8222-222222222222","name":"Carrier"}}}'
)

# A bot set to `full` whose caller and called number are both in the organisation's own country, so
# each carries its `national` form beside E.164 (siphon-pbx #270; field order from `CalledContext`
# and `CallerContext`). +99 is an unassigned country code, as in siphon-pbx's own tests.
BRIEF_CONTEXT_NATIONAL = (
    b'{"call_id":"b2b-00000000000000a1@example.invalid",'
    b'"instructions":"Ask what the caller wants.","options":[],"deadline_secs":30,'
    b'"context":{"version":1,"organisation":{"id":"00000000-0000-4000-8000-00000000000a",'
    b'"external_ref":"CUST-0042","name":"Example Office","time_zone":"Europe/Amsterdam",'
    b'"locale":"nl"},"called":{"number":"+995550100","national":"05550100",'
    b'"uri":"sip:05550100@pbx.example.invalid;user=phone"},"caller":{"number":"+995550142",'
    b'"national":"05550142","display_name":"Test Caller","privacy":"none"},'
    b'"direction":"inbound"}}'
)

# A call an S-CSCF handed over on ISC, so the network asserted who is calling beside the From the
# caller wrote. The `context` is the bytes siphon-pbx 466f980's `CallContext` serializer emitted
# (`crates/siphon-pbx-core/src/call_context.rs`, `build(BotContext::Full, ..)` with no trunk, as on
# ISC), inside the same `SessionBrief` envelope as the briefs above.
BRIEF_CONTEXT_ASSERTED = (
    b'{"call_id":"b2b-00000000000000a1@example.invalid","instructions":"Ask what the caller wants.'
    b'","options":[],"deadline_secs":30,"context":{"version":1,"organisation":{"id":"11111111-1111'
    b'-4111-8111-111111111111","external_ref":"CUST-0042","name":"Example Office","time_zone":"Eur'
    b'ope/Amsterdam","locale":"nl"},"called":{"number":"+15550100","uri":"sip:+15550100@pbx.exampl'
    b'e.invalid;user=phone"},"caller":{"number":"+15550199","display_name":"Test Caller","asserted'
    b'":"+15550142","privacy":"none"},"direction":"inbound","destinations":[{"name":"support","des'
    b'cription":"Problems with something already bought","modes":["cold","refer"]}],"any_number":f'
    b"alse}}"
)

# A bot set to `organisation` whose organisation lists transfer destinations (siphon-pbx #277):
# each by name, description and modes, never where it leads, and whether any number may be named.
# Field order from `CallContext` and `BriefDestination`; `destinations` and `any_number` come last.
BRIEF_CONTEXT_DESTINATIONS = (
    b'{"call_id":"b2b-00000000000000a1@example.invalid",'
    b'"instructions":"Ask what the caller wants.","options":[],"deadline_secs":30,'
    b'"context":{"version":1,"organisation":{"id":"00000000-0000-4000-8000-00000000000a",'
    b'"external_ref":"CUST-0042","name":"Example Office","time_zone":"Europe/Amsterdam",'
    b'"locale":"nl"},"destinations":[{"name":"support",'
    b'"description":"Problems with something already bought","modes":["cold","warm"]},'
    b'{"name":"front-desk","description":"Anything else","modes":["refer"]}],'
    b'"any_number":true}}'
)

# A bot set to `organisation`: `version` and `organisation` only.
BRIEF_CONTEXT_ORGANISATION = (
    b'{"call_id":"b2b-00000000000000a1@example.invalid",'
    b'"instructions":"Ask what the caller wants.","options":[],"deadline_secs":30,'
    b'"context":{"version":1,"organisation":{"id":"00000000-0000-4000-8000-00000000000a",'
    b'"external_ref":"CUST-0042","name":"Example Office","time_zone":"Europe/Amsterdam",'
    b'"locale":"en"}}}'
)

# An organisation with no external reference or locale yet (`null`, not left out), a called number
# that could not be put in E.164 (no `number`), a withheld caller (`privacy` alone), no trunk.
BRIEF_CONTEXT_UNSET = (
    b'{"call_id":"b2b-00000000000000a1@example.invalid",'
    b'"instructions":"Ask what the caller wants.","options":[],"deadline_secs":30,'
    b'"context":{"version":1,"organisation":{"id":"00000000-0000-4000-8000-00000000000a",'
    b'"external_ref":null,"name":"Example Office","time_zone":"Europe/Amsterdam",'
    b'"locale":null},"called":{"uri":"sip:5550199@pbx.example.invalid"},'
    b'"caller":{"privacy":"id"},"direction":"outbound"}}'
)

# What the route accepts as a report.
REPORT_CHOSE_SALES = b'{"outcome":"chose","option":"sales"}'
REPORT_FINISHED = b'{"outcome":"finished"}'
REPORT_FAILED = b'{"outcome":"failed","reason":"no speech service"}'

# A transfer request and its answers, as siphon-pbx #279's route reads and writes them
# (`TransferBody`, `TransferVerdictBody`, `TransferRefusalBody`; the values from its own API tests).
TRANSFER_TO_DESTINATION = b'{"destination":"support","mode":"cold","summary":"an order"}'
TRANSFER_TO_NUMBER = b'{"number":"+15550142","mode":"refer","summary":""}'
TRANSFER_COMPLETED = b'{"outcome":"completed"}'
TRANSFER_NO_ANSWER = b'{"outcome":"no_answer","reason":"nobody answered at the destination"}'
TRANSFER_QUEUED = b'{"outcome":"queued"}'
TRANSFER_REFUSED_WARM = (
    b'{"reason":"warm_not_yet_supported","message":"a warm transfer cannot be carried out by this '
    b'release; ask for cold or refer"}'
)
TRANSFER_BAD_REQUEST = (
    b'{"reason":"bad_request","message":"name exactly one of destination and number"}'
)

# A ready and a recording stop's answers, siphon-pbx 1.0.9 (#510). The ready bodies were checked to
# deserialize with a verbatim copy of the route's `ReadyBody` derive (`deny_unknown_fields`), and
# the answers are what a verbatim copy of `recording_answer` emitted, both compiled against its
# locked serde_json, which sorts keys (`crates/siphon-pbx-api/src/routes/voice.rs` and
# `voice_recording.rs`).
READY = b"{}"
READY_RECORD = b'{"record":true}'
# A ready naming the instance that is to take the media socket, checked the same way against the
# same `ReadyBody`, and the `422` bodies its `connect_refused` emits, one per reason it has.
READY_CONNECT = b'{"connect":"wss://bot-1.bots.example.com/stream"}'
READY_CONNECT_RECORD = b'{"connect":"wss://bot-1.bots.example.com/stream","record":true}'
READY_REFUSED_NOT_WEBSOCKET = b'{"reason":"connect is not a ws:// or wss:// address"}'
READY_REFUSED_TRANSPORT = (
    b'{"reason":"connect must be wss://, or ws:// to a private address this deployment allows"}'
)
READY_REFUSED_OUTSIDE_DOMAIN = b'{"reason":"connect is not under this bot\'s instance domain"}'
READY_REFUSED_NO_DOMAIN = (
    b'{"reason":"this bot has no instance domain, so it may not name an instance"}'
)
# A warm transfer naming the instance that holds the caller's session, siphon-pbx 1.0.10 (#523):
# the same `TransferBody` with its new optional `connect`, and the one refusal the transfer route
# adds of its own; an address outside the instance domain is refused with the ready's reasons.
TRANSFER_WARM_CONNECT = (
    b'{"destination":"support","mode":"warm","summary":"an order",'
    b'"connect":"wss://bot-1.bots.example.com/stream"}'
)
TRANSFER_REFUSED_CONNECT_NOT_WARM = b'{"reason":"connect is only for a warm transfer"}'
# siphon-pbx 1.0.10 also lets a bot name an instance by IP inside its `instance_network`, and
# words the connect refusals for both ready and transfer (one function) as follows.
CONNECT_REFUSED_NO_DOMAIN_OR_NETWORK = (
    b'{"reason":"this bot has no instance domain or instance network, '
    b'so it may not name an instance"}'
)
CONNECT_REFUSED_IP_WITHOUT_NETWORK = (
    b'{"reason":"connect is an IP address, and this bot has no instance network"}'
)
CONNECT_REFUSED_OUTSIDE_NETWORK = b'{"reason":"connect is not inside this bot\'s instance network"}'
CONNECT_REFUSED_NAME_WITHOUT_DOMAIN = (
    b'{"reason":"connect is a name, and this bot has no instance domain"}'
)
RECORDING_STOPPED = b'{"stopped":true}'
RECORDING_ALREADY_STOPPED = b'{"reason":"already_stopped","stopped":false}'
RECORDING_NONE = b'{"reason":"no_recording","stopped":false}'
RECORDING_ENGINE_REFUSED = (
    b'{"message":"the engine is draining","reason":"engine_refused","stopped":false}'
)
RECORDING_CALL_MOVED_ON = (
    b'{"message":"the call ended or moved on before the request was read",'
    b'"reason":"call_moved_on","stopped":false}'
)
RECORDING_NOT_ANSWERED = (
    b'{"message":"the call did not answer the request in time","reason":"not_answered",'
    b'"stopped":false}'
)
RECORDING_NOT_ON_A_CONSULT = (
    b'{"message":"a bot consulting a destination has no recording to stop",'
    b'"reason":"not_on_a_consult"}'
)

# A consult brief (siphon-pbx #285, `kind: consult`), from siphon-pbx's own e2e fixture
# (`deploy/e2e/voice-consult-brief.fixture.json`), keys as it publishes them: the original caller's
# context, no destinations, and the summary the caller's bot sent.
BRIEF_CONSULT = (
    b'{"call_id":"consult-00000000000000d1@example.invalid","context":{"any_number":false,"cal'
    b'led":{"national":"15550100","number":"+15550100","uri":"sip:+15550100@pbx.example.invali'
    b'd;user=phone"},"caller":{"display_name":"Test Caller","national":"15550142","number":"+1'
    b'5550142","privacy":"none"},"destinations":[],"direction":"inbound","organisation":{"exte'
    b'rnal_ref":"CUST-0042","id":"00000000-0000-4000-8000-00000000000a","locale":"nl","name":"'
    b'Example Office","time_zone":"Europe/Amsterdam"},"trunk":{"id":"22222222-2222-4222-8222-2'
    b'22222222222","name":"Carrier"},"version":1},"deadline_secs":60,"instructions":"You are c'
    b"alling support on behalf of a caller who is waiting on hold. Say who is calling and why,"
    b" using the summary, and ask whether they will take the call now. Report accept if they w"
    b'ill and decline if they will not; say nothing to them about anything else.","kind":"cons'
    b'ult","media":"engine_turns","options":[],"summary":"wants to change an order"}'
)

# What a consult reports (the route's `Report::Accept` and `Report::Decline`).
REPORT_ACCEPT = b'{"outcome":"accept"}'
REPORT_DECLINE = b'{"outcome":"decline","reason":"in a meeting"}'

# Placing a new call from a session, siphon-pbx 1.0.9's `/originate`. The requests were checked
# to deserialize with a verbatim copy of the route's `OriginateBody` (`deny_unknown_fields`), and
# the answers are what verbatim copies of its `202` body and `originate_refused` emitted, compiled
# against its locked serde_json, which sorts keys (`crates/siphon-pbx-api/src/routes/voice.rs`).
ORIGINATE_TO_DESTINATION = (
    b'{"destination":"support","instructions":"Ask when they can call the customer back."}'
)
ORIGINATE_TO_NUMBER = b'{"number":"+15550123","instructions":"Remind them of the appointment."}'
ORIGINATE_PLACED = b'{"placed":"b2b-00000000000000c1@example.invalid"}'
ORIGINATE_UNKNOWN_DESTINATION = (
    b'{"message":"billing is not a destination this call may be transferred to",'
    b'"refused":"unknown_destination"}'
)
ORIGINATE_RATE_LIMITED = (
    b'{"message":"the organisation has placed twenty calls in the last minute",'
    b'"refused":"rate_limited","retry_after_secs":30}'
)
ORIGINATE_CALL_MOVED_ON = (
    b'{"message":"the call ended or moved on before the request was read",'
    b'"refused":"call_moved_on"}'
)
ORIGINATE_INVALID = b'{"message":"name exactly one of destination and number","refused":"invalid"}'
ORIGINATE_NOT_ON_A_CONSULT = (
    b'{"message":"a bot consulting a destination cannot ask for a call; report accept or decline",'
    b'"refused":"not_on_a_consult"}'
)

# A call placed through the API with a label (siphon-pbx 1.0.10, #526): `external_ref` at the top
# level of the brief, beside `context` and not inside it. The bytes siphon-pbx-core's own
# `SessionBrief` serializer emitted at v1.0.10 (ee7d6b5), from its `brief_for` test helper with the
# label, an outbound direction and no options set, compiled in a scratch checkout outside this repo.
BRIEF_PLACED_CALL = (
    b'{"call_id":"placed-00000000000000e1@example.invalid","instructions":"Confirm the deliver'
    b'y window.","options":[],"deadline_secs":60,"media":"engine_turns","audio":{"echo_cancell'
    b'ation":true,"echo_delay_search_ms":256,"echo_long_tail":false,"echo_residual_suppression'
    b'":false,"noise_suppression":true,"ws_vad":true,"ws_vad_engine":"neural","ws_vad_min_spee'
    b'ch_ms":100,"ws_vad_threshold":1000000,"ws_vad_hangover_ms":200,"ws_barge_in":true,"ws_sa'
    b'mple_rate":16000},"context":{"version":1,"organisation":{"id":"11111111-1111-1111-1111-1'
    b'11111111111","external_ref":null,"name":"Example Office","time_zone":"Europe/Amsterdam",'
    b'"locale":null},"direction":"outbound","destinations":[],"any_number":false},"kind":"call'
    b'","external_ref":"order-1234"}'
)

# A call from a browser on a web-call token: `web_call` at the top level, between `kind` and
# `external_ref` in `SessionBrief`'s field order, the marker beside the id (`WebCallRef`). Derived
# from BRIEF_PLACED_CALL and siphon-pbx 1.0.19's definitions (d6f859b), not captured from its
# serializer.
BRIEF_WEB_CALL = BRIEF_PLACED_CALL.replace(
    b'"direction":"outbound"', b'"direction":"inbound"'
).replace(
    b'"external_ref":"order-1234"',
    b'"web_call":{"id":"5a7c1d3e-0000-4000-8000-000000000001","marker":"order-77"}',
)

# A call on a registering trunk whose carrier put the registration's username in the Request-URI, so
# `called.number` is that username as delivered and `called.routed` the number the inbound lookup
# matched (siphon-pbx #576; field order from `CalledContext`: number, national, uri, routed).
BRIEF_CONTEXT_ROUTED = (
    b'{"call_id":"b2b-00000000000000a2@example.invalid",'
    b'"instructions":"Ask what the caller wants.","options":[],"deadline_secs":30,'
    b'"context":{"version":1,"organisation":{"id":"00000000-0000-4000-8000-00000000000a",'
    b'"external_ref":"CUST-0042","name":"Example Office","time_zone":"Europe/Amsterdam",'
    b'"locale":"nl"},"called":{"number":"trunk-user",'
    b'"uri":"sip:trunk-user@pbx.example.invalid","routed":"+15550100"},'
    b'"caller":{"number":"+15550142","display_name":"Test Caller","privacy":"none"},'
    b'"direction":"inbound","trunk":{"id":"22222222-2222-4222-8222-222222222222",'
    b'"name":"Carrier"}}}'
)

# `GET /voice/sessions/{token}/destinations` (siphon-pbx 1.0.14): `DestinationsBody` with one
# destination of each kind, each a `DestinationReading` (name, then the flattened `Reading`'s tag).
DESTINATIONS_EACH_KIND = (
    b'{"destinations":[{"name":"support","kind":"extension","state":"busy"},'
    b'{"name":"desks","kind":"ring_group","available":2,"size":3},'
    b'{"name":"mobile","kind":"number","state":"unknown"},'
    b'{"name":"sales","kind":"queue","waiting":3,"agents_available":1,"longest_wait_secs":42,'
    b'"expected_wait_secs":null}],"partial":false}'
)
DESTINATIONS_PARTIAL = (
    b'{"destinations":[{"name":"support","kind":"extension","state":"available"}],"partial":true}'
)
DESTINATIONS_NOT_AVAILABLE = (
    b'{"reason":"not_available",'
    b'"message":"the state of the destinations could not be read just now"}'
)
