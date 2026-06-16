package com.aegis.mcp.controller;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

import java.io.BufferedReader;
import java.io.FileDescriptor;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.*;

@Component
public class McpStdioControllerChatgpt implements CommandLineRunner {

    private final ObjectMapper mapper = new ObjectMapper();

    private static final String JDBC_URL = env(
            "AEGIS_JDBC_URL",
            "jdbc:postgresql://localhost:5433/aegis_enterprise"
    );

    private static final String DB_USER = env(
            "AEGIS_DB_USER",
            "aegis_admin"
    );

    private static final String DB_PASS = env(
            "AEGIS_DB_PASS",
            "production_hardened_secret_pass"
    );

    @Override
    public void run(String... args) throws Exception {

        /*
         * FD 1 / stdout = MCP protocol only.
         * FD 2 / stderr = logs only.
         */
        PrintStream mcpProtocolOutput = new PrintStream(
                new FileOutputStream(FileDescriptor.out),
                true,
                StandardCharsets.UTF_8
        );

        /*
         * Redirect accidental System.out.println(...) calls to stderr.
         * This helps protect stdout from non-JSON logs.
         */
        System.setOut(System.err);

        /*
         * IMPORTANT:
         * This must go to stderr, not stdout.
         */
        System.err.println("[JVM BOOT] Headless Aegis MCP Control Plane Online.");

        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(new FileInputStream(FileDescriptor.in), StandardCharsets.UTF_8)
        )) {
            String jsonLine;

            while ((jsonLine = reader.readLine()) != null) {
                String trimmedLine = jsonLine.trim();

                if (trimmedLine.isEmpty()) {
                    continue;
                }

                JsonNode request = null;

                try {
                    request = mapper.readTree(trimmedLine);

                    JsonNode idNode = request.get("id");
                    String method = request.path("method").asText(null);
                    JsonNode params = request.get("params");

                    /*
                     * JSON-RPC notification:
                     * no id means no response should be returned.
                     */
                    boolean isNotification = idNode == null || idNode.isNull();

                    Object result;

                    switch (method) {
                        case "initialize" -> result = handleInitialize(params);
                        case "tools/list" -> result = handleToolsList();
                        case "tools/call" -> result = handleToolCall(params);
                        case "notifications/initialized" -> {
                            continue;
                        }
                        default -> {
                            if (!isNotification) {
                                writeError(
                                        mcpProtocolOutput,
                                        idNode,
                                        -32601,
                                        "Method not found: " + method
                                );
                            }
                            continue;
                        }
                    }

                    if (!isNotification) {
                        writeResult(mcpProtocolOutput, idNode, result);
                    }

                } catch (JsonProcessingException parseError) {
                    writeError(
                            mcpProtocolOutput,
                            null,
                            -32700,
                            "Parse error: invalid JSON-RPC frame"
                    );
                } catch (Exception rpcError) {
                    System.err.println("[MCP ERROR] " + rpcError.getMessage());

                    JsonNode idNode = request == null ? null : request.get("id");

                    writeError(
                            mcpProtocolOutput,
                            idNode,
                            -32603,
                            "Internal error"
                    );
                }
            }
        }

        /*
         * Do not close mcpProtocolOutput manually.
         * It wraps FileDescriptor.out, which is the process stdout.
         */
        mcpProtocolOutput.flush();
    }

    private Map<String, Object> handleInitialize(JsonNode params) {
        String protocolVersion = "2024-11-05";

        if (params != null && params.hasNonNull("protocolVersion")) {
            protocolVersion = params.get("protocolVersion").asText();
        }

        return Map.of(
                "protocolVersion", protocolVersion,
                "capabilities", Map.of(
                        "tools", Map.of()
                ),
                "serverInfo", Map.of(
                        "name", "aegis-java-mcp-server",
                        "version", "1.0.0"
                )
        );
    }

    private Map<String, Object> handleToolsList() {
        Map<String, Object> inputSchema = Map.of(
                "type", "object",
                "properties", Map.of(
                        "tenant_id", Map.of(
                                "type", "string",
                                "description", "Target tenant account workspace ID."
                        ),
                        "search_query", Map.of(
                                "type", "string",
                                "description", "Conversational string prompt parameter."
                        )
                ),
                "required", List.of("tenant_id", "search_query")
        );

        Map<String, Object> secureSearchTool = Map.of(
                "name", "secure_tenant_retriever",
                "description", "Queries the relational persistence catalog for document context matching tenant boundaries.",
                "inputSchema", inputSchema
        );

        return Map.of(
                "tools", List.of(secureSearchTool)
        );
    }

    private Map<String, Object> handleToolCall(JsonNode params) {
        if (params == null || params.isNull()) {
            return toolText("Missing tool call parameters.", true);
        }

        String name = params.path("name").asText(null);
        JsonNode arguments = params.path("arguments");

        if (!"secure_tenant_retriever".equals(name)) {
            return toolText("Tool not registered: " + name, true);
        }

        String tenantId = arguments.path("tenant_id").asText(null);
        String searchQuery = arguments.path("search_query").asText("");

        if (tenantId == null || tenantId.isBlank()) {
            return toolText("Missing required argument: tenant_id", true);
        }

        try (Connection conn = DriverManager.getConnection(JDBC_URL, DB_USER, DB_PASS)) {

            String selectSql = """
                    SELECT content
                    FROM public.vector_context
                    WHERE tenant_id = ?
                      AND (? = '' OR content ILIKE ?)
                    LIMIT 3;
                    """;

            try (PreparedStatement statement = conn.prepareStatement(selectSql)) {
                statement.setString(1, tenantId);
                statement.setString(2, searchQuery);
                statement.setString(3, "%" + searchQuery + "%");

                try (ResultSet rs = statement.executeQuery()) {
                    List<String> rows = new ArrayList<>();

                    while (rs.next()) {
                        rows.add(rs.getString("content"));
                    }

                    if (rows.isEmpty()) {
                        return toolText(
                                "Database query executed cleanly, but tenant isolation returned 0 rows.",
                                false
                        );
                    }

                    return toolText(
                            "MCP Secure Vault Context Found:\n\n" + String.join("\n\n---\n\n", rows),
                            false
                    );
                }
            }

        } catch (SQLException dbException) {
            System.err.println("[DB ERROR] " + dbException.getMessage());

            return toolText(
                    "Relational database context lookup failed due to internal database exception.",
                    true
            );
        }
    }

    private void writeResult(PrintStream out, JsonNode idNode, Object result) throws Exception {
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("jsonrpc", "2.0");
        response.put("id", toJsonCompatible(idNode));
        response.put("result", result);

        out.println(mapper.writeValueAsString(response));
        out.flush();
    }

    private void writeError(PrintStream out, JsonNode idNode, int code, String message) throws Exception {
        Map<String, Object> error = new LinkedHashMap<>();
        error.put("code", code);
        error.put("message", message);

        Map<String, Object> response = new LinkedHashMap<>();
        response.put("jsonrpc", "2.0");
        response.put("id", toJsonCompatible(idNode));
        response.put("error", error);

        out.println(mapper.writeValueAsString(response));
        out.flush();
    }

    private Map<String, Object> toolText(String text, boolean isError) {
        return Map.of(
                "content", List.of(
                        Map.of(
                                "type", "text",
                                "text", text
                        )
                ),
                "isError", isError
        );
    }

    private Object toJsonCompatible(JsonNode node) {
        if (node == null || node.isNull()) {
            return null;
        }

        return mapper.convertValue(node, Object.class);
    }

    private static String env(String key, String fallback) {
        String value = System.getenv(key);
        return value == null || value.isBlank() ? fallback : value;
    }
}