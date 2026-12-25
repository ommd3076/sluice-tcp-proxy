package com.sluice.proxy.protocol;

import java.nio.charset.StandardCharsets;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * HTTP/1.1 request or response. Header order and repeated fields are kept, and names match case-insensitively.
 * The body is the decoded entity body. It is never changed after construction, so copies may share it.
 */
public class HttpMessage {

    private static final Set<String> HOP_BY_HOP = Set.of("connection", "keep-alive", "proxy-connection",
            "proxy-authenticate", "proxy-authorization", "te", "trailer", "transfer-encoding", "upgrade");

    private final String startLine;
    private final List<Map.Entry<String, String>> headers;
    private final byte[] body;

    // Request fields (populated when parsed as a request)
    private String method;
    private String path;
    private String version;

    // Response fields (populated when parsed or built as a response)
    private int statusCode;
    private String reasonPhrase;

    public HttpMessage(String startLine, Map<String, String> headers, byte[] body) {
        this(startLine, entriesOf(headers), body);
    }

    HttpMessage(String startLine, List<Map.Entry<String, String>> headers, byte[] body) {
        this.startLine = startLine;
        this.headers = new ArrayList<>(headers);
        this.body = body != null ? body : new byte[0];
        parseStartLine(startLine);
    }

    private HttpMessage(HttpMessage other) {
        this.startLine = other.startLine;
        this.headers = new ArrayList<>(other.headers);
        this.body = other.body;
        this.method = other.method;
        this.path = other.path;
        this.version = other.version;
        this.statusCode = other.statusCode;
        this.reasonPhrase = other.reasonPhrase;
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
            this.method = parts[0];
            this.path = parts[1];
            this.version = parts[2];
        }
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

    /** First value of the header, or null. */
    public String getHeader(String name) {
        for (Map.Entry<String, String> h : headers) {
            if (h.getKey().equalsIgnoreCase(name)) {
                return h.getValue();
            }
        }
        return null;
    }

    /** Every value of the header, in order. */
    public List<String> getHeaders(String name) {
        List<String> values = new ArrayList<>();
        for (Map.Entry<String, String> h : headers) {
            if (h.getKey().equalsIgnoreCase(name)) {
                values.add(h.getValue());
            }
        }
        return Collections.unmodifiableList(values);
    }

    /** Replaces every value of the header with this one, keeping its position. */
    public void setHeader(String name, String value) {
        Map.Entry<String, String> entry = entry(name, value);
        int first = -1;
        for (int i = 0; i < headers.size(); i++) {
            if (headers.get(i).getKey().equalsIgnoreCase(name)) {
                first = i;
                break;
            }
        }
        headers.removeIf(h -> h.getKey().equalsIgnoreCase(name));
        headers.add(first < 0 ? headers.size() : first, entry);
    }

    public void addHeader(String name, String value) {
        headers.add(entry(name, value));
    }

    public void removeHeader(String name) {
        headers.removeIf(h -> h.getKey().equalsIgnoreCase(name));
    }

    /** First value of each header, keyed by lower-case name, in order. Unmodifiable. */
    public Map<String, String> getHeaders() {
        Map<String, String> first = new LinkedHashMap<>();
        for (Map.Entry<String, String> h : headers) {
            first.putIfAbsent(h.getKey().toLowerCase(Locale.ROOT), h.getValue());
        }
        return Collections.unmodifiableMap(first);
    }

    /** Every header line in order, as an unmodifiable list. */
    public List<Map.Entry<String, String>> headerEntries() {
        return Collections.unmodifiableList(new ArrayList<>(headers));
    }

    public byte[] getBody() {
        return body;
    }

    public String getBodyAsString() {
        return new String(body, StandardCharsets.UTF_8);
    }

    /** A copy whose headers can change without affecting this message. */
    public HttpMessage copy() {
        return new HttpMessage(this);
    }

    /** Removes hop-by-hop headers and every header named in a Connection header. */
    public void stripHopByHop() {
        Set<String> names = new HashSet<>(HOP_BY_HOP);
        for (String value : getHeaders("connection")) {
            for (String token : value.split(",")) {
                String t = token.trim().toLowerCase(Locale.ROOT);
                if (!t.isEmpty()) {
                    names.add(t);
                }
            }
        }
        // A sender must not be able to make the proxy drop the headers that route and frame the message.
        names.remove("host");
        names.remove("content-length");
        headers.removeIf(h -> names.contains(h.getKey().toLowerCase(Locale.ROOT)));
    }

    /**
     * Wire bytes for this message. Content-Length is the body length and Transfer-Encoding is dropped,
     * since the body is stored decoded. Connection is always close. The object is not changed.
     */
    public byte[] toBytes() {
        return serialise(false);
    }

    /**
     * Wire bytes with no body. Stored Content-Length headers are kept, so a HEAD response
     * keeps the length of the representation.
     */
    public byte[] toBytes(boolean omitBody) {
        return serialise(omitBody);
    }

    private byte[] serialise(boolean omitBody) {
        boolean withBody = !omitBody && bodyAllowed();
        StringBuilder sb = new StringBuilder();
        sb.append(startLine).append("\r\n");
        for (Map.Entry<String, String> h : headers) {
            String name = h.getKey();
            if (name.equalsIgnoreCase("connection") || name.equalsIgnoreCase("transfer-encoding")) {
                continue;
            }
            if (withBody && name.equalsIgnoreCase("content-length")) {
                continue;
            }
            sb.append(name).append(": ").append(h.getValue()).append("\r\n");
        }
        if (withBody) {
            sb.append("Content-Length: ").append(body.length).append("\r\n");
        }
        sb.append("Connection: close\r\n\r\n");
        byte[] head = sb.toString().getBytes(StandardCharsets.ISO_8859_1);
        if (!withBody || body.length == 0) {
            return head;
        }
        byte[] full = new byte[head.length + body.length];
        System.arraycopy(head, 0, full, 0, head.length);
        System.arraycopy(body, 0, full, head.length, body.length);
        return full;
    }

    private boolean bodyAllowed() {
        if (statusCode == 0) {
            return true;
        }
        return !(statusCode / 100 == 1 || statusCode == 204 || statusCode == 304);
    }

    public static HttpMessage response(int statusCode, String reason, String contentType, String bodyText) {
        byte[] bodyBytes = bodyText == null ? new byte[0] : bodyText.getBytes(StandardCharsets.UTF_8);
        HttpMessage msg = new HttpMessage("HTTP/1.1 " + statusCode + " " + reason, List.of(), bodyBytes);
        msg.addHeader("Content-Type", contentType != null ? contentType : "text/plain; charset=utf-8");
        msg.addHeader("Content-Length", String.valueOf(bodyBytes.length));
        msg.addHeader("Connection", "close");
        return msg;
    }

    /** A plain-text error response with the standard reason phrase. Status must be one of the proxy's statuses. */
    public static HttpMessage error(int status, String detail) {
        String reason = reasonFor(status);
        return response(status, reason, "text/plain; charset=utf-8",
                status + " " + reason + ": " + (detail == null ? "" : detail) + "\n");
    }

    private static String reasonFor(int status) {
        return switch (status) {
            case 400 -> "Bad Request";
            case 408 -> "Request Timeout";
            case 409 -> "Conflict";
            case 413 -> "Payload Too Large";
            case 428 -> "Precondition Required";
            case 429 -> "Too Many Requests";
            case 431 -> "Request Header Fields Too Large";
            case 500 -> "Internal Server Error";
            case 501 -> "Not Implemented";
            case 502 -> "Bad Gateway";
            case 503 -> "Service Unavailable";
            case 504 -> "Gateway Timeout";
            case 505 -> "HTTP Version Not Supported";
            default -> throw new IllegalArgumentException("no standard reason for status " + status);
        };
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

    private static List<Map.Entry<String, String>> entriesOf(Map<String, String> map) {
        List<Map.Entry<String, String>> list = new ArrayList<>();
        if (map != null) {
            map.forEach((k, v) -> list.add(entry(k, v)));
        }
        return list;
    }

    /** Validates a header line before it is stored: a token name, and a value with no CR, LF or NUL. */
    static Map.Entry<String, String> entry(String name, String value) {
        if (name == null || name.isEmpty() || !isToken(name)) {
            throw new IllegalArgumentException("invalid header name: " + name);
        }
        if (value == null) {
            throw new IllegalArgumentException("header value is null: " + name);
        }
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c == '\r' || c == '\n' || c == '\0') {
                throw new IllegalArgumentException("header value for " + name + " contains CR, LF or NUL");
            }
        }
        return new AbstractMap.SimpleImmutableEntry<>(name, value);
    }

    /** RFC 7230 token: visible ASCII except delimiters. */
    static boolean isToken(String s) {
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            boolean alnum = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
            if (!alnum && "!#$%&'*+-.^_`|~".indexOf(c) < 0) {
                return false;
            }
        }
        return true;
    }
}
