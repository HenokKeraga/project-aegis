import uuid
from typing import Annotated, Dict, Any, List
from typing_extensions import TypedDict
from langgraph.graph import StateGraph, START, END
from langgraph.checkpoint.postgres import PostgresSaver
from database_pool import pool, get_pooled_connection

# ==========================================
# 1. Define the Global State Space
# ==========================================
class AgentState(TypedDict):
    thread_id: str
    tenant_id: str
    user_query: str
    retrieved_chunks: List[str]
    agent_response: str
    tokens_consumed: int

# ==========================================
# 2. Node Implementation Layer
# ==========================================
def retrieve_semantic_context(state: AgentState) -> Dict[str, Any]:
    """Node A: Performs localized cosine-similarity proximity lookup under strict tenant security isolation gates."""
    tenant_id = state["tenant_id"]
    query_text = state["user_query"]

    print(f"\n[SECURITY ISOLATION GATE] Executing spatial search partition context for: {tenant_id}")

    # We borrow an isolated database connection slice from our thread-safe pool matrix
    with get_pooled_connection() as conn:
        with conn.cursor() as cursor:
            # Enforce Row-Level Security explicitly via multi-tenant column filtering binds
            # We pass a zeroed vector array to mock vector lookup matching parameters
            mock_embedding = "[" + ",".join(["0.0123"] * 1536) + "]"

            cursor.execute(
                """
                SELECT content FROM public.vector_context
                WHERE tenant_id = %s
                ORDER BY embedding <=> %s::vector
                    LIMIT 2;
                """,
                (tenant_id, mock_embedding)
            )
            records = cursor.fetchall()
            chunks = [row[0] for row in records]

    print(f"[DATA INTEGRITY] Retrieved {len(chunks)} relevant semantic structures out-of-band.")
    return {"retrieved_chunks": chunks}

def mock_llm_reasoning(state: AgentState) -> Dict[str, Any]:
    """Node B: Synthesizes retrieved enterprise database chunks into a deterministic answer."""
    chunks = state["retrieved_chunks"]
    if chunks:
        context_string = " | ".join(chunks)
        response = f"Verified across system catalogs. Resolved internal context: {context_string}"
    else:
        response = "System warning. Isolated multi-tenant search canvas returned zero rows."

    return {"agent_response": response, "tokens_consumed": 450}

def flush_telemetry_audit(state: AgentState) -> Dict[str, Any]:
    """Node C: Flushes immutable trace records down to our centralized audit ledger trail."""
    with get_pooled_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO public.agent_audit_trail
                (session_id, thread_id, tenant_id, tool_name, input_payload, output_payload, total_tokens, execution_cost, execution_status)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s);
                """,
                (
                    uuid.uuid4(),
                    state["thread_id"],
                    state["tenant_id"],
                    "semantic_retriever_tool",
                    '{"query": "claims_reconciliation"}',
                    '{"status": "success"}',
                    state["tokens_consumed"],
                    0.001350,
                    "COMPLETED"
                )
            )
    print("[TELEMETRY FLUSH] Appended out-of-band execution audit metric entry successfully.")
    return state

# ==========================================
# 3. Construct and Compile the Orchestration Topology
# ==========================================
workflow = StateGraph(AgentState)

# Add our active platform nodes into graph context mapping tracks
workflow.add_node("retrieve_context", retrieve_semantic_context)
workflow.add_node("reasoning_engine", mock_llm_reasoning)
workflow.add_node("audit_logger", flush_telemetry_audit)

# Map edge connections layout parameters linearly
workflow.add_edge(START, "retrieve_context")
workflow.add_edge("retrieve_context", "reasoning_engine")
workflow.add_edge("reasoning_engine", "audit_logger")
workflow.add_edge("audit_logger", END)

# Instantiate the Checkpointer to handle thread states persistence automations
# We link the primary app checkpointer to our shared operational pool
checkpointer = PostgresSaver(pool)
app = workflow.compile(checkpointer=checkpointer)

# ==========================================
# 4. Clean Single-Instance Runtime Main Thread
# ==========================================
if __name__ == "__main__":
    print("\n--- Booting Project Aegis Agent Execution Lifecycle Run ---")

    # SYSTEM STRAT: Create a transient, dedicated checkpointer image using a synchronous,
    # autocommit connection string to satisfy PostgreSQL's CREATE INDEX CONCURRENTLY rules.
    from psycopg import Connection
    from database_pool import DB_CONN_STRING

    print("[BOOTSTRAP] Provisioning LangGraph state tracking schemas concurrently...")
    with Connection.connect(DB_CONN_STRING, autocommit=True) as bootstrap_conn:
        # We instantiate an isolated saver explicitly tied to the raw autocommit socket
        bootstrap_saver = PostgresSaver(bootstrap_conn)
        bootstrap_saver.setup()
    print("[BOOTSTRAP] Checkpointer tables and concurrent indexes successfully verified.")

    execution_config = {"configurable": {"thread_id": "aegis_session_tx_999"}}
    initial_input = {
        "thread_id": "aegis_session_tx_999",
        "tenant_id": "CORP_ALPHA", # Matches rows written via Java Spark pipeline
        "user_query": "Verify data drift parameters for claims reconciliation.",
        "retrieved_chunks": [],
        "agent_response": "",
        "tokens_consumed": 0
    }

    # Executing the validated app variable cleanly
    final_output = app.invoke(initial_input, config=execution_config)

    print("\n--- Final Agent Execution Output Matrix ---")
    print(f"Response: {final_output['agent_response']}")
    print(f"Token Burn Count: {final_output['tokens_consumed']}")

    # Explicitly close out-of-band process threads to prevent thread pool teardown timeout stalls
    pool.close()