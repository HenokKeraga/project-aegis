import asyncio
import sys
import os
import json

# Absolute geographic binary target mapping
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
JAVA_SERVER_JAR_PATH = os.path.abspath(
    os.path.join(SCRIPT_DIR, "../../aegis-mcp-server/build/libs/aegis-mcp-server-1.0.0-SNAPSHOT.jar")
)

async def run_mcp_cross_language_pipeline():
    print("--- Initializing Aegis Model Context Protocol Client Interop Mesh ---")
    print(f"[PATH DIAGNOSTIC] Shaded Jar Footprint Location:\n -> {JAVA_SERVER_JAR_PATH}\n")

    if not os.path.exists(JAVA_SERVER_JAR_PATH):
        print(f"[FATAL ERROR] Compiled Spring Boot server jar was not located.")
        sys.exit(1)

    # Spawn the process, piping standard output cleanly to our async framework listener
    process = await asyncio.create_subprocess_exec(
        "java", "-jar", JAVA_SERVER_JAR_PATH,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=sys.stderr # Let any low-level driver or JVM exception bypass directly to console
    )

    print("[PROCESS SPAN] Java JVM sub-process initialized. Awaiting handshake verification sync...")

    # ==============================================================================
    # RESILIENT Headless HANDSHAKE SYNCHRONIZER
    # ==============================================================================
    while True:
        boot_line_bytes = await process.stdout.readline()
        if not boot_line_bytes:
            print("[FATAL ERROR] Stream closed unexpectedly during container bootstrap.")
            process.terminate()
            return

        boot_line = boot_line_bytes.decode().strip()
        print(f"   [Process Pipe Signal] {boot_line}")
        if "[JVM BOOT]" in boot_line:
            print("[HANDSHAKE SUCCESS] Java control surface verified as active and steady.")
            break
    # ==============================================================================

    # 1. Execute Protocol Handshake Pass: Discover capability tools exported by Spring Boot
    list_tools_frame = {
        "jsonrpc": "2.0",
        "method": "tools/list",
        "params": {},
        "id": 1
    }

    print("\n[TRANSMITTING] Emitting JSON-RPC request frame to standard input channel...")
    process.stdin.write((json.dumps(list_tools_frame) + "\n").encode())
    await process.stdin.drain()

    # Read the response token stream emitted from Java's standard output track
    print("[AWAITING] Reading standard output stream for tool listings response...")
    response_raw_bytes = await process.stdout.readline()

    response_payload = json.loads(response_raw_bytes.decode().strip())
    print("\n[PROTOCOL RESPONSE RECOVERED] Handshake success. Discovered capabilities:")
    print(json.dumps(response_payload, indent=2))

        # 2. Execute Tool Call Pass: Request secure multi-tenant RAG context retrieval
    call_tool_frame = {
        "jsonrpc": "2.0",
        "method": "tools/call",
        "params": {
            "name": "secure_tenant_retriever",
            "arguments": {
                "tenant_id": "CORP_ALPHA",
                "search_query": "claims_reconciliation"
            }
        },
        "id": 2
    }

    print("\n[TRANSMITTING] Dispatching high-velocity relational tool execution frame...")
    process.stdin.write((json.dumps(call_tool_frame) + "\n").encode())
    await process.stdin.drain()

    tool_response_bytes = await process.stdout.readline()
    tool_payload = json.loads(tool_response_bytes.decode().strip())

    print("\n[TOOL RUNTIME COMPLETION] Extracted data layer response via Spring Boot Gateway:")
    print(json.dumps(tool_payload, indent=2))

    # Cleanly terminate sub-process pipe matrices
    print("\n[TEARDOWN] Closing out-of-band communication pipes...")
    process.terminate()
    await process.wait()
    print("--- Polyglot MCP Bridge Execution Session Closed Cleanly ---")

if __name__ == "__main__":
    asyncio.run(run_mcp_cross_language_pipeline())