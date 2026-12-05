package com.sluice.proxy.protocol;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Immutable-friendly representation of an HTTP/1.1 request or response
 * parsed from or serialized to a raw TCP stream.
 */
public class HttpMessage {

    private String startLine;
    private final Map<String, String> headers;
    private byte[] body;

    // Request fields (populated when parsed as a request)
    private String method;
    private String path;
    private String version;

    // Response fields (populated when parsed or built as a response)
    private int statusCode;
    private String reasonPhrase;

    public HttpMessage(String startLine, Map<String, String> headers, byte[] body) {
        this.startLine = startLine;
        this.headers = new LinkedHashMap<>();
        if (headers != null) {
            headers.forEach((k, v) -> this.headers.put(normalizeKey(k), v));
        }
        this.body = body != null ? body : new byte[0];
        parseStartLine(startLine);
    }

    private void parseStartLine(String line) {
        if (line == null || line.isBlank()) {
            return;
        }
        String[] parts = line.trim().split("\\s+", 3);
        if (parts.length >= 2 && parts[0].startsWith("HTTP/")) {
            this.version = parts[0];
            try {
                this.statusCode = Integer.parseInt(parts[1]);
            } catch (NumberFormatException ignored) {
                this.statusCode = 500;
            }
            this.reasonPhrase = parts.length == 3 ? parts[2] : "";
        } else if (parts.length == 3) {
            this.method = parts[0].toUpperCase();
            this.path = parts[1];
            this.version = parts[2];
        }
    }

    private static String normalizeKey(String key) {
        return key == null ? "" : key.trim().toLowerCase();
    }

    public String getStartLine() {
        return startLine;
    }

    public String getMethod() {
        return method;
    }

    public String getPath() {
        return path;
    }

    public String getVersion() {
        return version;
    }

    public int getStatusCode() {
        return statusCode;
    }

    public String getReasonPhrase() {
        return reasonPhrase;
    }

    public String getHeader(String name) {
        return headers.get(normalizeKey(name));
    }

    public void setHeader(String name, String value) {
        headers.put(normalizeKey(name), value);
    }

    public Map<String, String> getHeaders() {
        return headers;
    }

    public byte[] getBody() {
        return body;
    }

    public String getBodyAsString() {
        return new String(body, StandardCharsets.UTF_8);
    }

    /**
     * Serializes this HTTP/1.1 message into raw wire bytes (CRLF-delimited).
     */
    public byte[] toBytes() {
        StringBuilder sb = new StringBuilder();
        sb.append(startLine).append("\r\n");
        headers.put("content-length", String.valueOf(body.length));
        headers.put("connection", "close");
        for (Map.Entry<String, String> entry : headers.entrySet()) {
            sb.append(entry.getKey()).append(": ").append(entry.getValue()).append("\r\n");
        }
        sb.append("\r\n");
        byte[] head = sb.toString().getBytes(StandardCharsets.ISO_8859_1);
        byte[] full = new byte[head.length + body.length];
        System.arraycopy(head, 0, full, 0, head.length);
        System.arraycopy(body, 0, full, head.length, body.length);
        return full;
    }

    public static HttpMessage response(int statusCode, String reason, String contentType, String bodyText) {
        byte[] bodyBytes = bodyText == null ? new byte[0] : bodyText.getBytes(StandardCharsets.UTF_8);
        Map<String, String> hdrs = new LinkedHashMap<>();
        hdrs.put("Content-Type", contentType != null ? contentType : "text/plain; charset=utf-8");
        hdrs.put("Content-Length", String.valueOf(bodyBytes.length));
        hdrs.put("Connection", "close");
        return new HttpMessage("HTTP/1.1 " + statusCode + " " + reason, hdrs, bodyBytes);
    }

    public static HttpMessage ok(String bodyText) {
        return response(200, "OK", "text/plain; charset=utf-8", bodyText);
    }

    public static HttpMessage badRequest(String detail) {
        return response(400, "Bad Request", "text/plain; charset=utf-8", "400 Bad Request: " + detail + "\n");
    }

    public static HttpMessage tooManyRequests(long retryAfterSeconds, String clientId) {
        HttpMessage msg = response(429, "Too Many Requests", "text/plain; charset=utf-8",
                "429 Too Many Requests: Token bucket exhausted for client " + clientId + "\n");
        msg.setHeader("Retry-After", String.valueOf(Math.max(1L, retryAfterSeconds)));
        return msg;
    }

    public static HttpMessage serviceUnavailable(String detail) {
        return response(503, "Service Unavailable", "text/plain; charset=utf-8",
                "503 Service Unavailable: " + detail + "\n");
    }
}
