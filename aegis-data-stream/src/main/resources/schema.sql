-- Enforce absolute schema boundaries within the database catalog context
CREATE SCHEMA IF NOT EXISTS public;

-- 1. Create Vector Workspace for Multi-Tenant Chunk Storage
CREATE TABLE IF NOT EXISTS public.vector_context (
                                                     chunk_id UUID PRIMARY KEY,
                                                     document_id UUID NOT NULL,
                                                     tenant_id VARCHAR(64) NOT NULL,
    content TEXT NOT NULL,
    embedding vector(1536), -- Vector data type assigned for OpenAI text-embedding-3-small
    metadata jsonb,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                             CONSTRAINT unique_chunk_per_tenant UNIQUE (tenant_id, chunk_id)
    );

-- Create a spatial index to optimize high-dimensional approximate nearest neighbor (ANN) searches
-- Using HNSW with cosine distance operator (<=>) for absolute search performance
CREATE INDEX IF NOT EXISTS vector_context_hnsw_idx
    ON public.vector_context
    USING hnsw (embedding vector_cosine_ops);

-- 2. Create the Append-Only Operational Telemetry Ledger
CREATE TABLE IF NOT EXISTS public.agent_audit_trail (
                                                        audit_id BIGSERIAL PRIMARY KEY,
                                                        session_id UUID NOT NULL,
                                                        thread_id VARCHAR(128) NOT NULL,
    tenant_id VARCHAR(64) NOT NULL,
    tool_name VARCHAR(128),
    input_payload jsonb,
    output_payload jsonb,
    total_tokens INT NOT NULL,
    execution_cost NUMERIC(10, 6) NOT NULL,
    execution_status VARCHAR(32) NOT NULL,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                             );

-- Create composite indexes over audit tracking nodes to accelerate multi-turn conversation retrieval paths
CREATE INDEX IF NOT EXISTS audit_tenant_session_idx ON public.agent_audit_trail(tenant_id, session_id);