import asyncio
import sys
import os
import json

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))

JAVA_SERVER_JAR_PATH = os.path.abspath(
    os.path.join(
        SCRIPT_DIR,
        "../../aegis-mcp-server/build/libs/aegis-mcp-server-1.0.0-SNAPSHOT.jar"
    )
)


async def send_json_rpc(process, frame):
    process.stdin.write((json.dumps(frame) + "\n").encode("utf-8"))
    await process.stdin.drain()


async def read_json_rpc(process, expected_id=None):
    while True:
        raw_bytes = await process.stdout.readline()

        if not raw_bytes:
            raise RuntimeError("Java stdout stream closed unexpectedly.")

        raw_line = raw_bytes.decode("utf-8").strip()

        if not raw_line:
            continue

        print(f"   [MCP STDOUT FRAME] {raw_line}")

        try:
            payload = json.loads(raw_line)
        except json.JSONDecodeError:
            raise RuntimeError(
                f"Java stdout was contaminated with non-JSON data:\n{raw_line}"
            )

        if expected_id is None:
            return payload

        if payload.get("id") == expected_id:
            return payload


async def run_mcp_cross_language_pipeline():
    print("--- Initializing Aegis Model Context Protocol Client Interop Mesh ---")
    print(f"[PATH DIAGNOSTIC] Shaded Jar Footprint Location:\n -> {JAVA_SERVER_JAR_PATH}\n")

    if not os.path.exists(JAVA_SERVER_JAR_PATH):
        print("[FATAL ERROR] Compiled Spring Boot server jar was not located.")
        sys.exit(1)

    process = await asyncio.create_subprocess_exec(
        "java",
        "-jar",
        JAVA_SERVER_JAR_PATH,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=sys.stderr
    )

    print("[PROCESS SPAWN] Java JVM sub-process initialized.")

    try:
        # ==============================================================================
        # 1. MCP INITIALIZE HANDSHAKE
        # ==============================================================================

        initialize_frame = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {
                    "name": "python-aegis-mcp-client",
                    "version": "1.0.0"
                }
            }
        }

        print("\n[TRANSMITTING] Sending MCP initialize request...")
        await send_json_rpc(process, initialize_frame)

        initialize_response = await read_json_rpc(process, expected_id=1)

        if "error" in initialize_response:
            print("[HANDSHAKE FAILED]")
            print(json.dumps(initialize_response, indent=2))
            process.terminate()
            return

        print("\n[HANDSHAKE SUCCESS] Java MCP initialize completed.")
        print(json.dumps(initialize_response, indent=2))

        # MCP initialized notification: notification has no id and expects no response
        initialized_notification = {
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        }

        print("\n[TRANSMITTING] Sending initialized notification...")
        await send_json_rpc(process, initialized_notification)

        # ==============================================================================
        # 2. LIST TOOLS
        # ==============================================================================

        list_tools_frame = {
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/list",
            "params": {}
        }

        print("\n[TRANSMITTING] Requesting tool list...")
        await send_json_rpc(process, list_tools_frame)

        tools_response = await read_json_rpc(process, expected_id=2)

        print("\n[PROTOCOL RESPONSE RECOVERED] Discovered MCP tools:")
        print(json.dumps(tools_response, indent=2))

        # ==============================================================================
        # 3. CALL TOOL
        # ==============================================================================

        call_tool_frame = {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "secure_tenant_retriever",
                "arguments": {
                    "tenant_id": "CORP_ALPHA",
                    "search_query": "claims_reconciliation"
                }
            }
        }

        print("\n[TRANSMITTING] Dispatching tool execution frame...")
        await send_json_rpc(process, call_tool_frame)

        tool_response = await read_json_rpc(process, expected_id=3)

        print("\n[TOOL RUNTIME COMPLETION] Tool response:")
        print(json.dumps(tool_response, indent=2))

    except Exception as ex:
        print(f"\n[FATAL ERROR] {ex}")

    finally:
        print("\n[TEARDOWN] Closing communication pipes...")

        if process.returncode is None:
            process.terminate()
            await process.wait()

        print("--- Polyglot MCP Bridge Execution Session Closed Cleanly ---")


if __name__ == "__main__":
    asyncio.run(run_mcp_cross_language_pipeline())