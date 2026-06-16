package com.aegis.mcp.dto;

import java.util.List;
import java.util.Map;

public class McpProtocolModels {

    // Standard JSON-RPC 2.0 Base Structure
    public static class JsonRpcRequest {
        public String jsonrpc = "2.0";
        public String method;
        public Map<String, Object> params;
        public Object id;
    }

    public static class JsonRpcResponse {
        public String jsonrpc = "2.0";
        public Object result;
        public Object id;

        public JsonRpcResponse(Object id, Object result) {
            this.id = id;
            this.result = result;
        }
    }

    // Tools Discovery Output Definition
    public static class ToolsListResult {
        public List<ToolDefinition> tools;

        public ToolsListResult(List<ToolDefinition> tools) {
            this.tools = tools;
        }
    }

    public static class ToolDefinition {
        public String name;
        public String description;
        public Map<String, Object> inputSchema;

        public ToolDefinition(String name, String description, Map<String, Object> inputSchema) {
            this.name = name;
            this.description = description;
            this.inputSchema = inputSchema;
        }
    }

    // Call Tool Execution Output Definition
    public static class ToolCallContent {
        public String type = "text";
        public String text;

        public ToolCallContent(String text) {
            this.text = text;
        }
    }

    public static class ToolCallResult {
        public List<ToolCallContent> content;
        public boolean isError = false;

        public ToolCallResult(String outputText) {
            this.content = List.of(new ToolCallContent(outputText));
        }
    }
}
