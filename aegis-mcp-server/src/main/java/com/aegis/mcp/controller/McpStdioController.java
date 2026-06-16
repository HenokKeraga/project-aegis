//package com.aegis.mcp.controller;
//
//
//import com.aegis.mcp.dto.McpProtocolModels.*;
//import com.fasterxml.jackson.databind.ObjectMapper;
//import org.springframework.boot.CommandLineRunner;
//import org.springframework.stereotype.Component;
//
//import java.io.BufferedReader;
//import java.io.InputStreamReader;
//import java.io.PrintStream;
//import java.io.FileOutputStream;
//import java.io.FileDescriptor;
//import java.sql.*;
//import java.util.List;
//import java.util.Map;
//
//@Component
//public class McpStdioController implements CommandLineRunner {
//
//    private final ObjectMapper mapper = new ObjectMapper();
//    private static final String JDBC_URL = "jdbc:postgresql://localhost:5433/aegis_enterprise";
//    private static final String DB_USER = "aegis_admin";
//    private static final String DB_PASS = "production_hardened_secret_pass";
//
//    @Override
//    public void run(String... args) throws Exception {
//        // Capture a clean, isolated reference to the native standard output stream file descriptor
//        java.io.PrintStream mcpProtocolOutput = new java.io.PrintStream(new java.io.FileOutputStream(java.io.FileDescriptor.out));
//
//        // Mute standard system prints to shield our clean JSON-RPC channel from garbage data contamination
//        System.setOut(System.err);
//
//        // Emit the precise startup handshake signal down the protocol out channel with an explicit newline
//        mcpProtocolOutput.println("[JVM BOOT] Headless Aegis MCP Control Plane Online.");
//        mcpProtocolOutput.flush();
//
//        try (BufferedReader reader = new BufferedReader(new InputStreamReader(System.in))) {
//            String jsonLine;
//            while ((jsonLine = reader.readLine()) != null) {
//                String trimmedLine = jsonLine.trim();
//                if (trimmedLine.isEmpty()) continue;
//
//                try {
//                    JsonRpcRequest request = mapper.readValue(trimmedLine, JsonRpcRequest.class);
//                    Object responseResult = null;
//
//                    if ("tools/list".equals(request.method)) {
//                        responseResult = handleToolsList();
//                    } else if ("tools/call".equals(request.method)) {
//                        responseResult = handleToolCall(request.params);
//                    }
//
//                    if (responseResult != null) {
//                        JsonRpcResponse response = new JsonRpcResponse(request.id, responseResult);
//                        String responseRawJson = mapper.writeValueAsString(response);
//
//                        // Stream directly down our clean protocol wire pipe
//                        mcpProtocolOutput.println(responseRawJson);
//                        mcpProtocolOutput.flush();
//                    }
//                } catch (Exception rpcError) {
//                    System.err.println("[MCP ERROR] Failed to evaluate inbound frame payload: " + rpcError.getMessage());
//                }
//            }
//        } finally {
//            mcpProtocolOutput.close();
//        }
//    }
//
//    private ToolsListResult handleToolsList() {
//        ToolDefinition secureSearchTool = new ToolDefinition(
//                "secure_tenant_retriever",
//                "Queries the relational persistence catalog for semantic document context matching tenant boundaries.",
//                Map.of(
//                        "type", "object",
//                        "properties", Map.of(
//                                "tenant_id", Map.of("type", "string", "description", "Target tenant account workspace ID."),
//                                "search_query", Map.of("type", "string", "description", "Conversational string prompt parameter.")
//                        ),
//                        "required", List.of("tenant_id", "search_query")
//                )
//        );
//        return new ToolsListResult(List.of(secureSearchTool));
//    }
//
//    private ToolCallResult handleToolCall(Map<String, Object> params) {
//        String name = (String) params.get("name");
//        Map<String, Object> arguments = (Map<String, Object>) params.get("arguments");
//
//        if ("secure_tenant_retriever".equals(name)) {
//            String tenantId = (String) arguments.get("tenant_id");
//
//            try (Connection conn = DriverManager.getConnection(JDBC_URL, DB_USER, DB_PASS)) {
//                String selectSql = "SELECT content FROM public.vector_context WHERE tenant_id = ? LIMIT 1;";
//                try (PreparedStatement statement = conn.prepareStatement(selectSql)) {
//                    statement.setString(1, tenantId);
//                    try (ResultSet rs = statement.executeQuery()) {
//                        if (rs.next()) {
//                            return new ToolCallResult("MCP Secure Vault Context Found: " + rs.getString("content"));
//                        } else {
//                            return new ToolCallResult("Database query executed cleanly, but multi-tenant isolation gate returned 0 rows.");
//                        }
//                    }
//                }
//            } catch (SQLException dbException) {
//                return new ToolCallResult("Relational database context lookup dropped due to internal tracking exception: " + dbException.getMessage());
//            }
//        }
//        return new ToolCallResult("Target tool lookup pattern not registered inside Java core engine mapping surfaces.");
//    }
//}