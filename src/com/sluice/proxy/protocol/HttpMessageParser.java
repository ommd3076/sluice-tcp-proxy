package com.sluice.proxy.protocol;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * Strict HTTP/1.1 parser for raw streams. Every failure is an {@link HttpProtocolException} carrying the
 * status to send. A clean end of stream before the first byte returns null. Only the head and framed body are
 * read, so a connection carries one message.
 */
public final class HttpMessageParser {

    private static final byte[] CONTINUE = "HTTP/1.1 100 Continue\r\n\r\n".getBytes(StandardCharsets.ISO_8859_1);
    private static final Pattern OTHER_VERSION = Pattern.compile("HTTP/\\d\\.\\d");
    private static final int READ_CHUNK = 8192;

    private enum Kind { NONE, LENGTH, CHUNKED, UNTIL_EOF }

    private record Framing(Kind kind, long length) {
    }

    private HttpMessageParser() {
    }

    /** Parses a request or a response, by its start line, with the default limits. */
    public static HttpMessage parse(InputStream in) throws IOException {
        return parse(in, HttpLimits.DEFAULT);
    }

    public static HttpMessage parse(InputStream in, HttpLimits limits) throws IOException {
        String start = readStartLine(in, limits);
        if (start == null) {
            return null;
        }
        if (start.startsWith("HTTP/")) {
            return readResponse(in, limits, start, null);
        }
        return readRequest(in, limits, start, null);
    }

    /**
     * Parses a request. When {@code continueTo} is not null and the client sends {@code Expect: 100-continue},
     * "100 Continue" is written there before the body is read.
     */
    public static HttpMessage parseRequest(InputStream in, HttpLimits limits, OutputStream continueTo) throws IOException {
        String start = readStartLine(in, limits);
        if (start == null) {
            return null;
        }
        if (start.startsWith("HTTP/")) {
            throw protocol(400, "a response was received where a request was expected");
        }
        return readRequest(in, limits, start, continueTo);
    }

    /**
     * Parses a response to a request with the given method. Interim 1xx responses are skipped. A HEAD response,
     * or a 204 or 304 response, has no body. Returns null when the stream ends before any byte.
     */
    public static HttpMessage parseResponse(InputStream in, HttpLimits limits, String requestMethod) throws IOException {
        String start = readStartLine(in, limits);
        if (start == null) {
            return null;
        }
        if (!start.startsWith("HTTP/")) {
            throw protocol(400, "a request was received where a response was expected");
        }
        return readResponse(in, limits, start, requestMethod);
    }

    private static HttpMessage readRequest(InputStream in, HttpLimits limits, String start, OutputStream continueTo)
            throws IOException {
        String[] parts = start.split(" ", -1);
        if (parts.length != 3) {
            throw protocol(400, "malformed request line");
        }
        if (!HttpMessage.isToken(parts[0])) {
            throw protocol(400, "invalid method");
        }
        if (!isTarget(parts[1])) {
            throw protocol(400, "invalid request target");
        }
        String version = checkVersion(parts[2]);

        List<Map.Entry<String, String>> headers = readHeaders(in, limits);
        Framing framing = framing(headers, false);
        boolean http11 = version.equals("HTTP/1.1");
        if (http11 && values(headers, "host").size() != 1) {
            throw protocol(400, "HTTP/1.1 request needs exactly one Host header");
        }
        if (http11 && continueTo != null && framing.kind() != Kind.NONE && expectsContinue(headers)) {
            continueTo.write(CONTINUE);
            continueTo.flush();
        }
        byte[] body = readBody(in, framing, limits);
        if (framing.kind() == Kind.CHUNKED) {
            headers = withDecodedLength(headers, body);
        }
        return new HttpMessage(start, headers, body);
    }

    private static HttpMessage readResponse(InputStream in, HttpLimits limits, String start, String requestMethod)
            throws IOException {
        String line = start;
        while (true) {
            int status = statusOf(line);
            List<Map.Entry<String, String>> headers = readHeaders(in, limits);
            Framing framing = framing(headers, true);
            if (status / 100 == 1) {
                line = readStartLine(in, limits);
                if (line == null) {
                    throw protocol(400, "connection closed before the final response");
                }
                continue;
            }
            boolean noBody = "HEAD".equals(requestMethod) || status == 204 || status == 304;
            if (noBody) {
                return new HttpMessage(line, headers, new byte[0]);
            }
            byte[] body = readBody(in, framing, limits);
            if (framing.kind() == Kind.CHUNKED) {
                headers = withDecodedLength(headers, body);
            }
            return new HttpMessage(line, headers, body);
        }
    }

    private static int statusOf(String line) throws HttpProtocolException {
        String[] parts = line.split(" ", 3);
        if (parts.length < 2) {
            throw protocol(400, "malformed status line");
        }
        checkVersion(parts[0]);
        if (parts[1].length() != 3 || !allDigits(parts[1])) {
            throw protocol(400, "invalid status code");
        }
        return Integer.parseInt(parts[1]);
    }

    private static String checkVersion(String version) throws HttpProtocolException {
        if (version.equals("HTTP/1.1") || version.equals("HTTP/1.0")) {
            return version;
        }
        if (OTHER_VERSION.matcher(version).matches()) {
            throw protocol(505, "HTTP version not supported");
        }
        throw protocol(400, "malformed HTTP version");
    }

    private static boolean isTarget(String target) {
        if (target.isEmpty()) {
            return false;
        }
        for (int i = 0; i < target.length(); i++) {
            char c = target.charAt(i);
            if (c < 0x21 || c > 0x7E) {
                return false;
            }
        }
        return true;
    }

    /** Frames the body from the headers. Rejects conflicting or unsupported framing. */
    private static Framing framing(List<Map.Entry<String, String>> headers, boolean response) throws HttpProtocolException {
        List<String> te = values(headers, "transfer-encoding");
        List<String> cl = values(headers, "content-length");
        if (!te.isEmpty() && !cl.isEmpty()) {
            throw protocol(400, "both Transfer-Encoding and Content-Length");
        }
        if (cl.size() > 1) {
            throw protocol(400, "repeated Content-Length");
        }
        if (!te.isEmpty()) {
            if (!String.join(",", te).equalsIgnoreCase("chunked")) {
                throw protocol(501, "only the chunked transfer coding is supported");
            }
            return new Framing(Kind.CHUNKED, 0);
        }
        if (cl.size() == 1) {
            String value = cl.get(0);
            if (value.isEmpty() || !allDigits(value)) {
                throw protocol(400, "invalid Content-Length");
            }
            String digits = value.replaceFirst("^0+(?=\\d)", "");
            if (digits.length() > 18) {
                return new Framing(Kind.LENGTH, Long.MAX_VALUE);
            }
            return new Framing(Kind.LENGTH, Long.parseLong(digits));
        }
        return new Framing(response ? Kind.UNTIL_EOF : Kind.NONE, 0);
    }

    private static byte[] readBody(InputStream in, Framing framing, HttpLimits limits) throws IOException {
        switch (framing.kind()) {
            case NONE:
                return new byte[0];
            case LENGTH:
                if (framing.length() > limits.maxBody() || framing.length() > Integer.MAX_VALUE) {
                    throw protocol(413, "body exceeds the limit");
                }
                return readFixed(in, (int) framing.length());
            case CHUNKED:
                return readChunked(in, limits);
            case UNTIL_EOF:
                return readToEnd(in, limits);
            default:
                throw new IllegalStateException(framing.kind().name());
        }
    }

    /** Reads exactly {@code length} bytes. The buffer grows with the bytes received, never ahead of them. */
    private static byte[] readFixed(InputStream in, int length) throws IOException {
        Buffer b = new Buffer(Math.min(length, READ_CHUNK));
        readExact(in, b, length);
        return b.toArray();
    }

    private static byte[] readChunked(InputStream in, HttpLimits limits) throws IOException {
        Buffer b = new Buffer(0);
        while (true) {
            String line = readLine(in, limits.maxStartLine(), 400, false);
            long size = chunkSize(line);
            if (size == 0) {
                break;
            }
            if (size > limits.maxBody() - b.size) {
                throw protocol(413, "decoded body exceeds the limit");
            }
            readExact(in, b, size);
            int cr = in.read();
            int lf = in.read();
            if (cr != '\r' || lf != '\n') {
                throw protocol(400, "chunk data is not followed by CRLF");
            }
        }
        readTrailers(in, limits);
        return b.toArray();
    }

    private static byte[] readToEnd(InputStream in, HttpLimits limits) throws IOException {
        Buffer b = new Buffer(0);
        while (true) {
            b.ensure(READ_CHUNK);
            int n = in.read(b.data, b.size, READ_CHUNK);
            if (n == -1) {
                return b.toArray();
            }
            b.size += n;
            if (b.size > limits.maxBody()) {
                throw protocol(413, "body exceeds the limit");
            }
        }
    }

    private static void readExact(InputStream in, Buffer b, long count) throws IOException {
        long left = count;
        while (left > 0) {
            int step = (int) Math.min(left, READ_CHUNK);
            b.ensure(step);
            int n = in.read(b.data, b.size, step);
            if (n == -1) {
                throw protocol(400, "connection closed inside the body");
            }
            b.size += n;
            left -= n;
        }
    }

    /** Hex chunk size. Extensions after ';' are ignored. Overflow is 400. */
    private static long chunkSize(String line) throws HttpProtocolException {
        int i = 0;
        int n = line.length();
        long value = 0;
        int digits = 0;
        while (i < n && hexValue(line.charAt(i)) >= 0) {
            if (value > (Long.MAX_VALUE >>> 4)) {
                throw protocol(400, "chunk size overflows");
            }
            value = value * 16 + hexValue(line.charAt(i));
            digits++;
            i++;
        }
        if (digits == 0) {
            throw protocol(400, "invalid chunk size");
        }
        while (i < n && (line.charAt(i) == ' ' || line.charAt(i) == '\t')) {
            i++;
        }
        if (i < n && line.charAt(i) != ';') {
            throw protocol(400, "invalid chunk size");
        }
        return value;
    }

    private static void readTrailers(InputStream in, HttpLimits limits) throws IOException {
        long used = 0;
        int count = 0;
        while (true) {
            long max = Math.max(0, limits.maxHeaderBytes() - used - 2);
            String line = readLine(in, max, 431, false);
            if (line.isEmpty()) {
                return;
            }
            used += line.length() + 2L;
            if (++count > limits.maxHeaders()) {
                throw protocol(431, "too many trailer fields");
            }
            parseField(line);
        }
    }

    private static List<Map.Entry<String, String>> readHeaders(InputStream in, HttpLimits limits) throws IOException {
        List<Map.Entry<String, String>> headers = new ArrayList<>();
        long used = 0;
        while (true) {
            long max = Math.max(0, limits.maxHeaderBytes() - used - 2);
            String line = readLine(in, max, 431, false);
            if (line.isEmpty()) {
                return headers;
            }
            used += line.length() + 2L;
            if (headers.size() + 1 > limits.maxHeaders()) {
                throw protocol(431, "too many header fields");
            }
            headers.add(parseField(line));
        }
    }

    private static Map.Entry<String, String> parseField(String line) throws HttpProtocolException {
        char first = line.charAt(0);
        if (first == ' ' || first == '\t') {
            throw protocol(400, "whitespace before the first header or obsolete line folding");
        }
        int colon = line.indexOf(':');
        if (colon <= 0) {
            throw protocol(400, "header line without a name");
        }
        String name = line.substring(0, colon);
        if (!HttpMessage.isToken(name)) {
            throw protocol(400, "invalid header name");
        }
        return new AbstractMap.SimpleImmutableEntry<>(name, trimOws(line.substring(colon + 1)));
    }

    /**
     * One CRLF-terminated line without the CRLF. A bare CR or LF, or a control character, is 400. A line longer
     * than {@code maxContent} fails with {@code overflowStatus} as soon as it passes the limit. End of stream
     * before the first byte returns null when {@code mayEnd}; otherwise it is 400.
     */
    private static String readLine(InputStream in, long maxContent, int overflowStatus, boolean mayEnd)
            throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream(64);
        long count = 0;
        while (true) {
            int b = in.read();
            if (b == -1) {
                if (count == 0 && mayEnd) {
                    return null;
                }
                throw protocol(400, "connection closed inside the message head");
            }
            if (b == '\r') {
                if (in.read() != '\n') {
                    throw protocol(400, "CR not followed by LF");
                }
                return out.toString(StandardCharsets.ISO_8859_1);
            }
            if (b == '\n') {
                throw protocol(400, "bare LF in the message head");
            }
            if ((b < 0x20 && b != '\t') || b == 0x7F) {
                throw protocol(400, "control character in the message head");
            }
            if (++count > maxContent) {
                throw protocol(overflowStatus, "line exceeds the size limit");
            }
            out.write(b);
        }
    }

    private static String readStartLine(InputStream in, HttpLimits limits) throws IOException {
        return readLine(in, limits.maxStartLine(), 431, true);
    }

    private static List<String> values(List<Map.Entry<String, String>> headers, String name) {
        List<String> values = new ArrayList<>();
        for (Map.Entry<String, String> h : headers) {
            if (h.getKey().equalsIgnoreCase(name)) {
                values.add(h.getValue());
            }
        }
        return values;
    }

    private static boolean expectsContinue(List<Map.Entry<String, String>> headers) {
        for (String v : values(headers, "expect")) {
            if (v.equalsIgnoreCase("100-continue")) {
                return true;
            }
        }
        return false;
    }

    private static List<Map.Entry<String, String>> withDecodedLength(List<Map.Entry<String, String>> headers, byte[] body) {
        headers.removeIf(h -> h.getKey().equalsIgnoreCase("transfer-encoding"));
        headers.add(new AbstractMap.SimpleImmutableEntry<>("Content-Length", String.valueOf(body.length)));
        return headers;
    }

    private static String trimOws(String s) {
        int start = 0;
        int end = s.length();
        while (start < end && (s.charAt(start) == ' ' || s.charAt(start) == '\t')) {
            start++;
        }
        while (end > start && (s.charAt(end - 1) == ' ' || s.charAt(end - 1) == '\t')) {
            end--;
        }
        return s.substring(start, end);
    }

    private static boolean allDigits(String s) {
        for (int i = 0; i < s.length(); i++) {
            if (s.charAt(i) < '0' || s.charAt(i) > '9') {
                return false;
            }
        }
        return !s.isEmpty();
    }

    private static int hexValue(char c) {
        if (c >= '0' && c <= '9') {
            return c - '0';
        }
        if (c >= 'a' && c <= 'f') {
            return c - 'a' + 10;
        }
        if (c >= 'A' && c <= 'F') {
            return c - 'A' + 10;
        }
        return -1;
    }

    private static HttpProtocolException protocol(int status, String message) {
        return new HttpProtocolException(status, message);
    }

    /** Growable byte buffer. Capacity follows the bytes actually received. */
    private static final class Buffer {
        private byte[] data;
        private int size;

        Buffer(int initial) {
            data = new byte[Math.max(16, initial)];
        }

        void ensure(int extra) throws HttpProtocolException {
            long need = (long) size + extra;
            if (need <= data.length) {
                return;
            }
            if (need > Integer.MAX_VALUE - 8) {
                throw protocol(413, "body exceeds the limit");
            }
            long grown = Math.max(need, data.length * 2L);
            data = Arrays.copyOf(data, (int) Math.min(Integer.MAX_VALUE - 8, grown));
        }

        byte[] toArray() {
            return size == data.length ? data : Arrays.copyOf(data, size);
        }
    }
}
