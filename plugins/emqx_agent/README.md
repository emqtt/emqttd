# MQTT Agent

MQTT Agent turns EMQX from MQTT infrastructure into an MQTT-native AI orchestration platform.

MQTT Agent enables EMQX to run event-driven AI automation that reacts to client events using EMQX's connectivity capabilities.

Unlike popular human-facing agents, it is not primarily a chat interface.
It is built for humanless AI automation: many devices, many concurrent workflows, restricted access to external systems, and auditable tool use.

Instead of wiring together a broker, API gateway, serverless runtime, AI service, workflow engine, and integration platform, MQTT Agent brings those primitives into one MQTT-native runtime.

The plugin is organized around three composable primitives available via MQTT topics:

- **Tools**: reusable, schema-validated capabilities for MQTT publishing, MQTT request/reply, HTTP calls, database queries, etc.
- **Sessions**: addressable LLM conversations routed over MQTT topics. A session is the context keeper: it owns conversation history, pending events, queued requests, tool-call state, and usage counters.
- **Pipelines**: event-triggered workflow instances that orchestrate tool and session invocations to handle MQTT events.

This makes EMQX a place where connected-device events can directly trigger safe AI workflows: LLMs only see approved tools, tools can enforce topic and resource boundaries, sessions can track usage, and pipelines can run at EMQX scale with OTP fault isolation.

## What It Enables

- **Bring AI to MQTT operations**: connected-device events can directly trigger model-assisted decisions, enrichment, inspection, classification, and follow-up actions.
- **Keep automation close to the broker**: workflows run where MQTT connectivity, routing, authorization boundaries, and operational telemetry already exist.
- **Constrain what AI can do**: LLMs receive only approved tools, and each tool can be scoped to specific topics, endpoints, databases, or streams.
- **Handle machine-scale event flow**: automation is built for many devices and many concurrent workflows, not for a single human chat session.

## MQTT Agent Interface

MQTT Agent uses MQTT topics to provide features. Agent topics use `$` prefixes so they are MQTT system topics and are not matched by ordinary `#` subscriptions.

### MQTT Access Control (ACL)

Before enabling MQTT Agent, configure MQTT authentication and authorization for `$cap/#`, `$sess/#`, and `$pipe/#`.
Deny publish and subscribe access to these topics unless a client needs an explicit grant.
The `$` prefix does not restrict access.

Use authenticated usernames in the examples below. Do not give these clients superuser access.
Place the rules before broader rules in `acl.conf`. If you use multiple authorization sources, make sure no earlier source grants broader access to these topics.

#### Basic usage

To trigger pipelines without monitoring Agent activity, allow each authenticated publisher to publish only to the event topics it needs.
Deny all other publish and subscribe access to `$evt/#`, `$cap/#`, `$sess/#`, and `$pipe/#`.

Suppose the `temperature-check` pipeline triggers on `$evt/factory/line-1/temperature`.
Allow `temperature-sensor` to publish to that exact topic.

```erlang
{allow, {username, "temperature-sensor"}, publish, ["$evt/factory/line-1/temperature"]}.
{deny, all, all, ["$evt/#", "$cap/#", "$sess/#", "$pipe/#"]}.
```

If other authenticated clients publish events, add a separate publish rule for each client and its required topics before the deny rule. Do not grant publish access to all of `$evt/#`.

#### Monitor interactions or call tools

- Give monitoring clients subscribe access only to the interactions they need to watch. Agent messages can contain application data.
- Give tool callers publish access only to the request topics for the tool instances they need. Give them subscribe access to the corresponding response topics.
- Keep session topics read-only for monitoring clients. If a client needs to send session frames directly, grant publish access only to the required session input topics.
- Keep tool responses, session output, and pipeline events read-only for MQTT clients. If you use `message__request`, grant trusted MQTT responders publish access to the reply topics they need.

To add monitoring or tool calls to the policy above, insert these rules before its deny rule. They let `agent-monitor` watch the `alerts` tool and the `temperature-check` pipeline. They let `alerts-caller` invoke only the `alerts` tool and subscribe to its replies.

```erlang
{allow, {username, "agent-monitor"}, subscribe, [
    "$cap/message__publish/alerts/request/+",
    "$cap/message__publish/alerts/response/+",
    "$pipe/temperature-check/inst/+/events"
]}.
{allow, {username, "alerts-caller"}, publish, ["$cap/message__publish/alerts/request/+"]}.
{allow, {username, "alerts-caller"}, subscribe, ["$cap/message__publish/alerts/response/+"]}.
```

#### Authorize a `message__request` responder

Set **Response topic scope** (`response_topic_scope`) in the tool configuration
to choose which responders may answer. For example, `foo/bar` produces
`$cap/mqtt_response/foo/bar/<nonce>`. Grant the responder subscribe access to
its request topic and publish access to the matching reply topics:

```erlang
{allow, {username, "camera-a"}, subscribe, ["devices/room1/camera/a"]}.
{allow, {username, "camera-a"}, publish, ["$cap/mqtt_response/foo/bar/+"]}.
```

Place these grants before the deny rule. The scope must consist of nonempty
topic levels without wildcards, and no level may start or end with whitespace.
Leave the scope blank for `$cap/mqtt_response/<nonce>` and grant publish access
to `$cap/mqtt_response/+`. That grant does not match replies of tools that set a
scope. Tools that share a scope also share a responder publish grant.

Responders must publish to the exact
MQTT 5 Response Topic supplied with each request. Responders that already do
this need no code change. Before upgrading, add the grants for the new reply
topics. Remove the old `$cap/tmp/response/+` grant after all nodes
have upgraded and outstanding requests have completed.

## Tools

Tools are restricted actions that may be used directly by a pipeline step or provided to an LLM step of a pipeline.

Tools are addressed by type and ID: `type@id`. Type identifies the tool implementation, e.g., making an HTTP request or querying a database. `id` identifies the set of configured options and constraints for the tool.

### Tool Topics

Tool calls are MQTT request/response exchanges. The caller publishes a JSON request to the tool instance request topic (`$cap/<type>/<tool_id>/request/<req_id>`) and waits for a JSON response on the matching response topic (`$cap/<type>/<tool_id>/response/<req_id>`):

Percent-encode the type, tool ID, and request ID separately. Leave letters `A-Z` and `a-z`, digits, and `-._~` unchanged. Encode every other UTF-8 byte as `%` followed by two uppercase hex digits. Use `%20` for a space. For example, tool `echo@a/b` with request ID `1` uses `$cap/echo/a%2Fb/request/1` and `$cap/echo/a%2Fb/response/1`. JSON fields keep their original values.

Use the encoded levels in MQTT clients, subscriptions, and ACLs. The broker ignores a request topic that does not follow this encoding and sends no response.

Before upgrading, find types, tool IDs, and request IDs that contain characters other than letters, digits, and `-._~`. Update exact ACL rules, publishers, and response subscriptions that use them. For example:

- The tool ID `a:b` becomes `a%3Ab`.
- The tool ID `a%2Fb` becomes `a%252Fb`. The level `a%2Fb` now names the tool ID `a/b`.
- The request ID `a/b` becomes the single level `a%2Fb`. Publish requests to `.../request/a%2Fb` instead of `.../request/a/b`.

Topics for types and IDs that use only letters, digits, and `-._~` do not change. Response filters that end in `/response/+` still match.

The tool decodes the request payload, validates the `args` field against the tool input schema, executes the action, and publishes the result to the response topic with the same `req_id`.

For example, invoking `message__publish@alerts` with request ID `req-42` uses:

- `$cap/message__publish/alerts/request/req-42` as the request topic
- `$cap/message__publish/alerts/response/req-42` as the response topic

Assume the `alerts` instance has the topic prefix `factory/line-1/alerts/` and a payload schema that accepts the object below. The caller publishes this request payload to the request topic:

```jsonc
// PUBLISH $cap/message__publish/alerts/request/req-42
{
  "args": {
    "topic": "temperature",
    "payload": {"severity": "warning", "reason": "temperature_high"}
  },
  "iid": "pipeline-instance-id",
  "sid": "session-id",
  "trace_id": "trace-id"
}
```

After publishing the MQTT message, the tool publishes this response payload to the response topic:

```jsonc
// PUBLISH $cap/message__publish/alerts/response/req-42
{
  "req_id": "req-42",
  "trace_id": "trace-id",
  "iid": "pipeline-instance-id",
  "sid": "session-id",
  "tool": {"type": "message__publish", "id": "alerts"},
  "response": {
    "status": "ok",
    "result": {"topic": "factory/line-1/alerts/temperature"}
  }
}
```

### Types, Instances, and Contexts

Tool type is the generic implementation. Tool ID is a configured instance of that implementation. The instance carries a context: fixed configuration that the caller cannot change at invocation time.

For example, `postgresql__query` is a generic PostgreSQL query executor. By itself, it only knows how to render SQL parameters, run a prepared query through an EMQX PostgreSQL connection, and return rows. A configured instance makes it a narrower capability:

```json
{
  "type": "postgresql__query",
  "id": "orders_by_device",
  "desc": "Read recent orders for one device",
  "resource": "pg-main",
  "query": "select id, status, created_at from orders where device_id = ${device_id} order by created_at desc limit 10"
}
```

This creates the tool reference `postgresql__query@orders_by_device`. A pipeline or LLM step can call that reference with `{"device_id": "dev-001"}`, but it cannot choose another database connection, run arbitrary SQL, remove the `where` clause, or change the limit. Those fixed parts live in the instance context associated with `orders_by_device`.

The same pattern applies to other tool types: a `message__publish` instance fixes the publish boundary, an `http` instance fixes the endpoint shape, and stream or KV instances fix the storage target.

### Built-In Tool Types

| Tool type | Purpose |
|---|---|
| `message__publish` | Publish MQTT messages under a configured topic prefix. |
| `message__request` | Send MQTT 5 request/reply messages and wait for a response. |
| `http` | Call external HTTP endpoints with schema-defined input. |
| `postgresql__query` | Execute parameterized PostgreSQL queries through a configured connection. |
| `stream__write` | Write keyed data into an EMQX stream. |
| `stream__read` | Read keyed data from an EMQX stream. |
| `stream__del` | Delete keyed data or clear an EMQX stream. |
| `kv__write` | Write a key-value entry to a last-value EMQX stream. |
| `kv__read` | Read a key-value entry from a last-value EMQX stream. |
| `kv__read_all` | Read all key-value entries from a last-value EMQX stream. |
| `kv__del` | Delete one key-value entry from a last-value EMQX stream. |
| `kv__clear` | Clear all key-value entries from a last-value EMQX stream. |

### HTTP Tool Headers

The Agent API masks the values of sensitive `http` tool headers, such as `Authorization` and `Cookie`, as `******`. When a tool is saved with masked values, the stored values are kept.

When a tool is saved, its header names are converted to lowercase, and only the last header with each name is kept. HTTP header names are case-insensitive, and a header that allows several values takes them as one comma-separated value.

### Image Handling

The `http` and `message__request` tools can extract images from tool responses so multimodal data can be passed to the LLM safely. OpenAI-compatible APIs do not accept images embedded directly in tool response messages, so Agent replaces extracted images in the payload with `Image <id>` placeholders and returns the image data as separate attachments.

Image extraction supports two modes:

- `autodiscover_images`: scans response payloads for `data:image/...;base64,...` values.
- `images`: explicitly selects image locations with paths such as `.image_url` or `.` for the root value.

When an HTTP tool uses `payload_type: "binary"`, binary image responses can also be extracted when the response content type is an image media type such as `image/png`.

#### Autodiscovery example

Assume an HTTP tool returns JSON with an inline data URI:

```json
{
  "inspection_status": "accepted",
  "image_url": "data:image/png;base64,iVBORw0KGgoAAA...",
  "comment": "front camera frame"
}
```

With `autodiscover_images` enabled, the tool reply's `response` object contains the sanitized result plus extracted attachments:

```json
{
  "status": "ok",
  "result": {
    "body": {
      "inspection_status": "accepted",
      "image_url": "Image .image_url",
      "comment": "front camera frame"
    },
    "status_code": 200,
    "headers": {"content-type": "application/json"}
  },
  "attachments": [
    {
      "id": ".image_url",
      "type": "image",
      "mime_type": "image/png",
      "data": "iVBORw0KGgoAAA..."
    }
  ]
}
```

The response without `attachments` is then passed to an LLM as the tool response, and `attachments` are passed as additional multimodal data.

#### Explicit path example

If the response has several image-like fields, configure only the one the model should inspect:

```json
{
  "autodiscover_images": false,
  "images": [".inspection.photo"]
}
```

For this response:

```json
{
  "inspection": {
    "photo": "data:image/jpeg;base64,/9j/4AAQSk...",
    "thumbnail": "data:image/jpeg;base64,/9j/2wBD..."
  }
}
```

Only `.inspection.photo` is extracted; `thumbnail` stays as ordinary payload data. The complete `response` object looks like this:

```json
{
  "status": "ok",
  "result": {
    "body": {
      "inspection": {
        "photo": "Image .inspection.photo",
        "thumbnail": "data:image/jpeg;base64,/9j/2wBD..."
      }
    },
    "status_code": 200,
    "headers": {"content-type": "application/json"}
  },
  "attachments": [
    {
      "id": ".inspection.photo",
      "type": "image",
      "mime_type": "image/jpeg",
      "data": "/9j/4AAQSk..."
    }
  ]
}
```

#### Binary response example

If an HTTP tool configured with `payload_type: "binary"` receives raw PNG bytes with `Content-Type: image/png`, the binary is treated as the root "value":

```text
Content-Type: image/png

<raw PNG bytes>
```

The root payload is represented as `Image .` and the PNG bytes are attached separately:

```json
{
  "status": "ok",
  "result": {
    "body": "Image .",
    "status_code": 200,
    "headers": {"content-type": "image/png"}
  },
  "attachments": [
    {
      "id": ".",
      "type": "image",
      "mime_type": "image/png",
      "data": "iVBORw0KGgoAAA..."
    }
  ]
}
```

### Meta-Tools

Meta-tools read and modify Agent configuration. The plugin does not run them by default.
The configuration can store meta-tool definitions, but the plugin does not start them and
rejects their invocation. To run them for a trusted builder workflow, set
`enable_builder_tools = true` in the Agent plugin configuration.

- `agent__create_tool`
- `agent__update_tool`
- `agent__delete_tool`
- `agent__query_tools`
- `agent__create_pipeline`
- `agent__update_pipeline`
- `agent__delete_pipeline`
- `agent__query_pipelines`
- `agent__insert_pipeline_step`
- `agent__update_pipeline_step`
- `agent__delete_pipeline_step`
- `agent__query_providers`
- `agent__query_connections`

## Sessions

Sessions are addressable LLM state machines routed over MQTT topics. A session owns conversation history, pending events, queued requests, tool-call state, and usage counters.

Session traffic uses two topic schemas:

- `$sess/in/<sid>` -- inbound frames to the session.
- `$sess/out/<sid>` -- outbound frames from the session.

Each session is identified by a `sid` (session ID). Persistent session IDs are derived from the step's key expression. Nonpersistent session IDs are derived from the pipeline instance and step.

Inbound frames on `$sess/in/<sid>`:

| Frame type | Purpose |
|---|---|
| `request` | Start LLM work with a provider, model, instructions, input, tools, and persistence settings. |
| `tool_result` | Return the result of a tool call requested by the session. |
| `event` | Add new event context to the next LLM turn. |
| `stop` | Explicitly terminate the session. |

Outbound frames on `$sess/out/<sid>`:

| Frame type | Purpose |
|---|---|
| `intermediate` | Stream an intermediate model chunk before the turn finishes. Carries `chunk_type` such as `content` and the chunk bytes in `chunk`. |
| `tool_request` | Ask the waiting pipeline to invoke a tool through `$cap/...`. |
| `final` | Finish the current LLM turn and return the result plus usage counters. |
| `error` | Report a session-side failure, such as an unavailable provider or history compaction error. |

Every outbound frame includes `sid`, `iid`, `trace_id`, and accumulated `usage`. Model reasoning/thinking chunks are not published or retained; content chunks are published as `intermediate` frames.

Enabling persistence means the session does not stop after `final` is published. It continues to exist and may receive further requests, forming a multi-turn conversation.

## Pipelines

A pipeline definition contains an ID, an MQTT trigger, and ordered steps. When an incoming MQTT message matches the trigger topic filter, MQTT Agent starts a pipeline instance with the message available as `$.event` in the pipeline context.

Pipeline trigger topics are ordinary MQTT topic filters matched against `$evt/...` event topics, for example:

```text
$evt/device/+/done
```

Pipeline lifecycle events are published as JSON to:

```text
$pipe/<pipeline_id>/inst/<iid>/events
```

Supported step types:

- `call_tool`: invoke a tool such as MQTT publish, HTTP, PostgreSQL, KV, or stream storage and write its result into context.
- `llm_loop`: send work to a session, expose selected tools as LLM tools, and store the final or structured result when the session replies. The LLM tool name is the tool reference with each character other than letters, digits, `_`, and `-` replaced by `_`, cut to its last 64 characters. The tools of one step must have distinct LLM tool names.
- `break`: stop the pipeline early based on a context value.

### Pipeline Context

The pipeline context is a binary-keyed map shared by all steps in one pipeline instance. It starts with `{event: event_payload}`. Step inputs can reference previous values with JSONPath-like strings such as `$.event.device_id` or `$.inspection.status`; step outputs are written with `result_path` set for the step, for example `$.inspection`.

### Pipeline Logic

A pipeline is a single-turn handler: one trigger event creates one pipeline instance, the instance coordinates ordered work for that event, publishes completion or failure, and terminates. It is not a long-running human-facing agent loop.

This is intentional. A human-facing agent often relies on a human adding prompts back into the main session with feedback, making a turn-based dialog the natural outer model. MQTT Agent targets humanless interaction: events arrive from devices, broker hooks, subscriptions, rules, external systems, and other automated sources. There is no single human dialog to keep alive. Instead, pipelines handle individual events, sessions provide LLM continuity when needed, and `kv_*` or `stream_*` tools provide explicit workflow memory across events.

Pipelines can be active or draft; draft pipelines are stored but do not run until activated.

### LLM Step Key Expression

To emulate multi-turn dialogs, one may still use an `llm_loop` step with a persistent LLM session. In this case, this step uses the session identifier produced by the step's _key expression_ for each pipeline instance. Using different key expressions, one may have a separate session for each `clientid`, topic, or other criterion.

## Management Surface

The main admin UI is served through the plugin API gateway:

```text
/api/v5/plugin_api/emqx_agent/ui
```

The same management surface is available through plugin API paths under `/api/v5/plugin_api/emqx_agent`:

| Path | Purpose |
|---|---|
| `/tools` | List and create tools. |
| `/tools/:type/:id` | Get, update, or delete a tool. |
| `/tools/statuses` | Inspect runtime tool reconciliation status. |
| `/connections` | List and create tool connections. |
| `/connections/:id` | Get, update, or delete a connection. |
| `/connections/:id/start` | Enable and reconcile a connection. |
| `/connections/:id/stop` | Disable and reconcile a connection. |
| `/connections/statuses` | Inspect runtime connection status. |
| `/providers` | List configured AI providers. |
| `/pipelines` | List and create pipeline definitions. |
| `/pipelines/:id` | Get, update, or delete a pipeline. |

## Demo Pages

The source tree includes two standalone browser demos. The plugin bundle does not include them.

- **Pipeline Builder**: a chat-style interface for building event-driven AI workflows.
- **Apple Box Conveyor**: an MQTT/AI workflow demo that simulates inspecting apple boxes.

Serve the demo files locally from the repository root:

```bash
python3 -m http.server 8000 --bind 127.0.0.1 --directory plugins/emqx_agent/examples
```

Run EMQX with the plugin enabled before provisioning demo resources.
Both demos require an OpenAI-compatible API key:

```bash
export OPENAI_API_KEY='sk-...'
```

Optional environment variables:

| Variable | Default | Purpose |
|---|---|---|
| `EMQX_BASE_URL` | `http://localhost:18083/api/v5/plugin_api/emqx_agent` | MQTT Agent plugin API base URL. |
| `EMQX_CORE_BASE_URL` | `http://localhost:18083/api/v5` | EMQX core API base URL for AI provider management. |
| `EMQX_API_CREDS` | `key:secret` | Basic-auth API credentials. |
| `OPENAI_BASE_URL` | `https://api.openai.com/v1` | OpenAI-compatible API base URL. |
| `OPENAI_MODEL` | script-specific default | Model used by the demo pipeline. |
| `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD` | `pgsql`, `5432`, `mqtt`, `root`, `public` | PostgreSQL connection used by demo tools. |

Provision the Apple Box Conveyor demo:

```bash
python3 plugins/emqx_agent/demo_apple_box_init.py
```

The script creates the `apple-inspector` AI provider, a PostgreSQL connection, apple-box tools,
a database table, and an active `apple-box-inspection` pipeline.
Open the [Apple Box Conveyor page](http://127.0.0.1:8000/apple-box.html).

Enable the [meta-tools](#meta-tools) before provisioning the Pipeline Builder demo:

```bash
python3 plugins/emqx_agent/demo_builder_init.py
```

The script creates the builder AI provider, a PostgreSQL connection, builder meta-tools,
a reply tool, a database table, and an active `pipeline-builder` pipeline.
Open the [Pipeline Builder page](http://127.0.0.1:8000/builder.html).

In either demo, set **Broker WS** to your EMQX MQTT WebSocket URL and select **Connect**.
The default URL is `ws://localhost:8083/mqtt`.

The Apple Box initializer recreates its named demo assets. The Pipeline Builder initializer and the teardown script delete all configured Agent pipelines, tools, and connections, including resources unrelated to the demos. To run the teardown script:

```bash
python3 plugins/emqx_agent/demo_teardown.py
```

## Build and Test

Build the plugin from the repository root:

```bash
make plugin-emqx_agent
```

Run this plugin's Common Test suites:

```bash
./scripts/ct/run.sh --app plugins/emqx_agent
```

The command above does not forward host API key environment variables, so LLM-backed demo suites are skipped. To run them with the default provider, pass `OPENAI_API_KEY` into the container command:

```bash
./scripts/ct/run.sh --app plugins/emqx_agent -- env OPENAI_API_KEY="$OPENAI_API_KEY" make plugins/emqx_agent-ct
```

For another provider, also pass `EMQX_AGENT_TEST_LLM_PROVIDER` and its API key.

## Development

Build, install, enable, and start the plugin on the node:

```bash
plugins/emqx_agent/script/start_dev.sh
```

The admin UI is available through the plugin API gateway at:

```text
/api/v5/plugin_api/emqx_agent/ui
```
