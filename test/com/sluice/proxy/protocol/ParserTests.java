package com.sluice.proxy.protocol;

import com.sluice.proxy.testing.T;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.SequenceInputStream;
import java.lang.management.ManagementFactory;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Arrays;
import java.util.TreeMap;

public final class ParserTests {

    private static final long MB = 1024L * 1024L;

    private static boolean allowedStatus(int status) {
        return status == 400 || status == 408 || status == 413 || status == 431 || status == 501 || status == 505;
    }

    private record Reject(String name, String mode, String raw, int status) {
    }

    /** Every rejection in PLAN.md, each with its exact status. mode: request, response or any. */
    private static final List<Reject> REJECTS = List.of(
            new Reject("Transfer-Encoding with Content-Length", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 2\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n", 400),
            new Reject("repeated Content-Length, equal", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 2\r\nContent-Length: 2\r\n\r\nhi", 400),
            new Reject("repeated Content-Length, different", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 2\r\nContent-Length: 3\r\n\r\nhi", 400),
            new Reject("Content-Length with plus sign", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: +2\r\n\r\nhi", 400),
            new Reject("Content-Length negative", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: -2\r\n\r\nhi", 400),
            new Reject("Content-Length with inner space", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 2 2\r\n\r\nhi", 400),
            new Reject("Content-Length hexadecimal", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 0x2\r\n\r\nhi", 400),
            new Reject("Content-Length empty", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: \r\n\r\nhi", 400),
            new Reject("Content-Length with letters", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 2a\r\n\r\nhi", 400),
            new Reject("whitespace before header colon", "request",
                    "GET / HTTP/1.1\r\nHost : a\r\n\r\n", 400),
            new Reject("obsolete line folding", "request",
                    "GET / HTTP/1.1\r\nHost: a\r\nX-A: a\r\n b\r\n\r\n", 400),
            new Reject("leading space before first header", "request",
                    "GET / HTTP/1.1\r\n Host: a\r\n\r\n", 400),
            new Reject("bare LF inside headers", "request",
                    "GET / HTTP/1.1\r\nHost: a\r\nX-A: a\nX-B: b\r\n\r\n", 400),
            new Reject("bare CR inside headers", "request",
                    "GET / HTTP/1.1\r\nHost: a\r\nX-A: a\rX-B: b\r\n\r\n", 400),
            new Reject("bare LF in start line", "request",
                    "GET / HTTP/1.1\nHost: a\r\n\r\n", 400),
            new Reject("bare CR in start line", "request",
                    "GET /\r HTTP/1.1\r\nHost: a\r\n\r\n", 400),
            new Reject("end of stream inside the head", "request",
                    "GET / HTTP/1.1\r\nHost: a\r\n", 400),
            new Reject("end of stream inside the start line", "request",
                    "GET / HTT", 400),
            new Reject("header name with a space", "request",
                    "GET / HTTP/1.1\r\nHost: a\r\nBad Name: x\r\n\r\n", 400),
            new Reject("header name with parenthesis", "request",
                    "GET / HTTP/1.1\r\nHost: a\r\nBad(Name): x\r\n\r\n", 400),
            new Reject("empty header name", "request",
                    "GET / HTTP/1.1\r\nHost: a\r\n: x\r\n\r\n", 400),
            new Reject("header line without a colon", "request",
                    "GET / HTTP/1.1\r\nHost: a\r\nNoColonHere\r\n\r\n", 400),
            new Reject("control character in a header value", "request",
                    "GET / HTTP/1.1\r\nHost: a\r\nX-A: a\u0001b\r\n\r\n", 400),
            new Reject("NUL in a header value", "request",
                    "GET / HTTP/1.1\r\nHost: a\r\nX-A: a\u0000b\r\n\r\n", 400),
            new Reject("HTTP/1.1 without Host", "request",
                    "GET / HTTP/1.1\r\nX: a\r\n\r\n", 400),
            new Reject("HTTP/1.1 with two Host headers", "request",
                    "GET / HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n", 400),
            new Reject("non-ASCII request target", "request",
                    "GET /\u00e9 HTTP/1.1\r\nHost: a\r\n\r\n", 400),
            new Reject("request line with two spaces", "request",
                    "GET /  HTTP/1.1\r\nHost: a\r\n\r\n", 400),
            new Reject("request line with two parts", "request",
                    "GET /\r\nHost: a\r\n\r\n", 400),
            new Reject("invalid method character", "request",
                    "G@T / HTTP/1.1\r\nHost: a\r\n\r\n", 400),
            new Reject("malformed HTTP version", "request",
                    "GET / HTTP/1\r\nHost: a\r\n\r\n", 400),
            new Reject("transfer coding gzip, chunked", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: gzip, chunked\r\n\r\n", 501),
            new Reject("transfer coding gzip alone", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: gzip\r\n\r\n", 501),
            new Reject("chunked listed twice", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\nTransfer-Encoding: chunked\r\n\r\n", 501),
            new Reject("HTTP/2.0 request", "request",
                    "GET / HTTP/2.0\r\nHost: a\r\n\r\n", 505),
            new Reject("HTTP/3.0 request", "request",
                    "GET / HTTP/3.0\r\nHost: a\r\n\r\n", 505),
            new Reject("response where a request is expected", "request",
                    "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n", 400),
            new Reject("chunk size overflows 64 bits", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n10000000000000000\r\n", 400),
            new Reject("chunk size with 16 hex digits", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\nffffffffffffffff\r\n", 400),
            new Reject("chunk size not hexadecimal", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n", 400),
            new Reject("chunk size line too long", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n3" + ";".repeat(9000) + "\r\nabc\r\n0\r\n\r\n", 400),
            new Reject("chunk data not followed by CRLF", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabcXY", 400),
            new Reject("chunk data followed by bare LF", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\n\r\n0\r\n\r\n", 400),
            new Reject("chunked body ends inside chunk data", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nab", 400),
            new Reject("chunked body without the last chunk", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n", 400),
            new Reject("chunked body ends after the zero chunk", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\n", 400),
            new Reject("chunked decoded size over 8 MB", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n800001\r\n", 413),
            new Reject("declared Content-Length over 8 MB", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 8388609\r\n\r\n", 413),
            new Reject("Content-Length with 20 digits", "request",
                    "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 99999999999999999999\r\n\r\n", 413),
            new Reject("response with repeated Content-Length", "response",
                    "HTTP/1.1 200 OK\r\nContent-Length: 1\r\nContent-Length: 1\r\n\r\nx", 400),
            new Reject("response with Transfer-Encoding and Content-Length", "response",
                    "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Length: 1\r\n\r\n", 400),
            new Reject("response with gzip transfer coding", "response",
                    "HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip\r\n\r\n", 501),
            new Reject("status with two digits", "response",
                    "HTTP/1.1 20 OK\r\n\r\n", 400),
            new Reject("status with four digits", "response",
                    "HTTP/1.1 2000 OK\r\n\r\n", 400),
            new Reject("response bare LF in headers", "response",
                    "HTTP/1.1 200 OK\nX: a\r\n\r\n", 400),
            new Reject("response obsolete line folding", "response",
                    "HTTP/1.1 200 OK\r\nX-A: a\r\n b\r\n\r\n", 400),
            new Reject("response HTTP/2.0", "response",
                    "HTTP/2.0 200 OK\r\n\r\n", 505),
            new Reject("response end of stream inside the head", "response",
                    "HTTP/1.1 200 OK\r\nSet-Cookie: a=1\r\n", 400),
            new Reject("request where a response is expected", "response",
                    "GET / HTTP/1.1\r\nHost: a\r\n\r\n", 400),
            new Reject("response with a CR-only line", "response",
                    "HTTP/1.1 200 OK\r\nX-A: a\rB\r\n\r\n", 400),
            new Reject("any: HTTP/1.1 request without Host", "any",
                    "GET / HTTP/1.1\r\nX: a\r\n\r\n", 400),
            new Reject("any: start line control character", "any",
                    "GET /\u0007 HTTP/1.1\r\nHost: a\r\n\r\n", 400)
    );

    private ParserTests() {
    }

    public static void register() {
        for (Reject r : REJECTS) {
            T.test("parser rejects " + r.name() + " with " + r.status(), () -> {
                HttpProtocolException e = T.throwsA(HttpProtocolException.class,
                        () -> parseMode(r.mode(), in(r.raw()), HttpLimits.DEFAULT));
                T.eq(r.status(), e.status(), "status for " + r.name());
            });
        }
        registerAccepting();
        registerLimits();
        registerChunked();
        registerFraming();
        registerHeaders();
        registerSocket();
        registerRandom();
    }

    private static void registerAccepting() {
        T.test("parser: HTTP/1.0 request needs no Host", () -> {
            HttpMessage m = HttpMessageParser.parseRequest(in("GET /x HTTP/1.0\r\nX-A: 1\r\n\r\n"), HttpLimits.DEFAULT, null);
            T.eq("GET", m.getMethod(), "method");
            T.eq("/x", m.getPath(), "path");
        });
        T.test("parser: request with one Host and repeated fields keeps them", () -> {
            HttpMessage m = HttpMessageParser.parseRequest(
                    in("GET / HTTP/1.1\r\nHost: a\r\nAccept: x\r\nAccept: y\r\n\r\n"), HttpLimits.DEFAULT, null);
            T.eq(List.of("x", "y"), m.getHeaders("accept"), "repeated Accept");
            T.eq("a", m.getHeader("HOST"), "case-insensitive Host");
        });
        T.test("parser: Connection naming host and content-length must not strip Host", () -> {
            HttpMessage m = HttpMessageParser.parseRequest(
                    in("POST / HTTP/1.1\r\nHost: a\r\nConnection: host, content-length\r\nContent-Length: 2\r\n\r\nhi"),
                    HttpLimits.DEFAULT, null);
            m.stripHopByHop();
            T.eq("a", m.getHeader("Host"), "Host kept after stripHopByHop");
        });
        T.test("parser: clean end of stream before any byte returns null", () -> {
            T.check(HttpMessageParser.parse(in("")) == null, "parse");
            T.check(HttpMessageParser.parseRequest(in(""), HttpLimits.DEFAULT, null) == null, "parseRequest");
            T.check(HttpMessageParser.parseResponse(in(""), HttpLimits.DEFAULT, "GET") == null, "parseResponse");
        });
    }

    private static void registerLimits() {
        T.test("limits: start line at 8192 bytes passes, 8193 gives 431", () -> {
            String atLimit = "GET /" + "a".repeat(8192 - 14) + " HTTP/1.1";
            T.eq(8192, atLimit.length(), "fixture length");
            HttpMessage m = HttpMessageParser.parseRequest(in(atLimit + "\r\nHost: a\r\n\r\n"), HttpLimits.DEFAULT, null);
            T.eq(atLimit, m.getStartLine(), "start line at limit");
            String over = "GET /" + "a".repeat(8193 - 14) + " HTTP/1.1";
            HttpProtocolException e = T.throwsA(HttpProtocolException.class,
                    () -> HttpMessageParser.parseRequest(in(over + "\r\nHost: a\r\n\r\n"), HttpLimits.DEFAULT, null));
            T.eq(431, e.status(), "one past the start line limit");
        });
        T.test("limits: header block at 32768 bytes passes, 32769 gives 431", () -> {
            int fixed = "Host: a\r\n".length() + "X-Pad: ".length() + 2;
            String atLimit = "Host: a\r\nX-Pad: " + "a".repeat(32768 - fixed) + "\r\n";
            T.eq(32768, atLimit.length(), "fixture: header block is exactly the limit");
            HttpMessage m = HttpMessageParser.parseRequest(in("GET / HTTP/1.1\r\n" + atLimit + "\r\n"), HttpLimits.DEFAULT, null);
            T.eq(2, m.headerEntries().size(), "header count at byte limit");
            String over = "Host: a\r\nX-Pad: " + "a".repeat(32769 - fixed) + "\r\n";
            HttpProtocolException e = T.throwsA(HttpProtocolException.class,
                    () -> HttpMessageParser.parseRequest(in("GET / HTTP/1.1\r\n" + over + "\r\n"), HttpLimits.DEFAULT, null));
            T.eq(431, e.status(), "one past the header block limit");
        });
        T.test("limits: 100 header fields pass, 101 gives 431", () -> {
            StringBuilder ok = new StringBuilder("GET / HTTP/1.1\r\nHost: a\r\n");
            for (int i = 1; i < 100; i++) {
                ok.append("X-N").append(i).append(": v\r\n");
            }
            HttpMessage m = HttpMessageParser.parseRequest(in(ok + "\r\n"), HttpLimits.DEFAULT, null);
            T.eq(100, m.headerEntries().size(), "100 fields");
            HttpProtocolException e = T.throwsA(HttpProtocolException.class,
                    () -> HttpMessageParser.parseRequest(in(ok + "X-N100: v\r\n\r\n"), HttpLimits.DEFAULT, null));
            T.eq(431, e.status(), "101 fields");
        });
        T.test("limits: body of exactly 8 MB passes", () -> {
            byte[] body = new byte[(int) (8 * MB)];
            body[body.length - 1] = 'z';
            byte[] head = bytes("POST / HTTP/1.1\r\nHost: a\r\nContent-Length: " + body.length + "\r\n\r\n");
            HttpMessage m = HttpMessageParser.parseRequest(new ByteArrayInputStream(concat(head, body)), HttpLimits.DEFAULT, null);
            T.eq(body, m.getBody(), "8 MB body");
        });
        T.test("limits: a custom body limit of 10 rejects an 11-byte body with 413", () -> {
            HttpLimits small = new HttpLimits(8192, 32768, 100, 10);
            HttpProtocolException e = T.throwsA(HttpProtocolException.class, () -> HttpMessageParser.parseRequest(
                    in("POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 11\r\n\r\nhello world"), small, null));
            T.eq(413, e.status(), "one past the body limit");
            HttpMessage ok = HttpMessageParser.parseRequest(
                    in("POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 10\r\n\r\nhello worl"), small, null);
            T.eq(10, ok.getBody().length, "at the body limit");
        });
        T.test("limits: read-to-EOF response over the body limit gives 413", () -> {
            HttpLimits small = new HttpLimits(8192, 32768, 100, 4);
            HttpProtocolException e = T.throwsA(HttpProtocolException.class, () -> HttpMessageParser.parseResponse(
                    in("HTTP/1.0 200 OK\r\n\r\nhello"), small, "GET"));
            T.eq(413, e.status(), "read-to-EOF over the limit");
        });
    }

    private static void registerChunked() {
        T.test("chunked: extensions ignored, trailers dropped, length recomputed", () -> {
            String raw = "POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n"
                    + "3;name=\"v\";x\r\nabc\r\n4\r\ndefg\r\n0\r\nX-Trailer: 1\r\n\r\n";
            HttpMessage m = HttpMessageParser.parseRequest(in(raw), HttpLimits.DEFAULT, null);
            T.eq("abcdefg", m.getBodyAsString(), "decoded body");
            T.eq(null, m.getHeader("X-Trailer"), "trailer dropped");
            T.eq(null, m.getHeader("Transfer-Encoding"), "transfer-encoding replaced");
            T.eq("7", m.getHeader("Content-Length"), "content-length of decoded body");
        });
        T.test("chunked: one byte per read gives the same body", () -> {
            byte[] raw = bytes("POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n"
                    + "3;x=1\r\nabc\r\n2\r\nde\r\n0\r\nT: 1\r\n\r\n");
            HttpMessage m = HttpMessageParser.parseRequest(oneByteAtATime(raw), HttpLimits.DEFAULT, null);
            T.eq("abcde", m.getBodyAsString(), "split reads");
        });
        T.test("chunked: response with one byte per read", () -> {
            byte[] raw = bytes("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n");
            HttpMessage m = HttpMessageParser.parseResponse(oneByteAtATime(raw), HttpLimits.DEFAULT, "GET");
            T.eq("hello", m.getBodyAsString(), "chunked response body");
        });
        T.test("chunked: empty body", () -> {
            HttpMessage m = HttpMessageParser.parseRequest(
                    in("POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n"), HttpLimits.DEFAULT, null);
            T.eq(0, m.getBody().length, "empty chunked body");
        });
        T.test("chunked: decoded size exactly 8 MB passes", () -> {
            byte[] data = new byte[(int) (8 * MB)];
            byte[] head = bytes("POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n800000\r\n");
            byte[] tail = bytes("\r\n0\r\n\r\n");
            HttpMessage m = HttpMessageParser.parseRequest(new ByteArrayInputStream(concat(head, data, tail)),
                    HttpLimits.DEFAULT, null);
            T.eq(data, m.getBody(), "8 MB chunk");
        });
        T.test("chunked: decoded size over the cap is 413 across chunks", () -> {
            HttpLimits small = new HttpLimits(8192, 32768, 100, 10);
            HttpProtocolException e = T.throwsA(HttpProtocolException.class, () -> HttpMessageParser.parseRequest(
                    in("POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n6\r\nworld!\r\n0\r\n\r\n"),
                    small, null));
            T.eq(413, e.status(), "second chunk pushes past the cap");
        });
        T.test("chunked: trailer block over the header limit gives 431", () -> {
            HttpLimits tiny = new HttpLimits(8192, 20, 100, 1000);
            HttpProtocolException e = T.throwsA(HttpProtocolException.class, () -> HttpMessageParser.parseRequest(
                    in("POST / HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nX-Long-Trailer: value\r\n\r\n"),
                    tiny, null));
            T.eq(431, e.status(), "trailer too large");
        });
    }

    private static void registerFraming() {
        T.test("content-length 2147483647 with a tiny body fails without a large allocation", () -> {
            com.sun.management.ThreadMXBean mx =
                    (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
            T.check(mx.isThreadAllocatedMemorySupported(), "thread allocation counting is not supported");
            if (!mx.isThreadAllocatedMemoryEnabled()) {
                mx.setThreadAllocatedMemoryEnabled(true);
            }
            long tid = Thread.currentThread().getId();
            HttpLimits generous = new HttpLimits(8192, 32768, 100, 4L * 1024 * 1024 * 1024);
            String raw = "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 2147483647\r\n\r\nhi";
            T.throwsA(HttpProtocolException.class, () -> HttpMessageParser.parseRequest(in(raw), generous, null));
            InputStream input = in(raw);
            long before = mx.getThreadAllocatedBytes(tid);
            HttpProtocolException e = T.throwsA(HttpProtocolException.class,
                    () -> HttpMessageParser.parseRequest(input, generous, null));
            long allocated = mx.getThreadAllocatedBytes(tid) - before;
            T.eq(400, e.status(), "truncated body status");
            T.check(allocated < MB, "allocated " + allocated + " bytes for a 2147483647-byte declaration");
        });
        T.test("content-length 2147483647 under the default limit gives 413 with no allocation", () -> {
            com.sun.management.ThreadMXBean mx =
                    (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
            if (!mx.isThreadAllocatedMemoryEnabled()) {
                mx.setThreadAllocatedMemoryEnabled(true);
            }
            long tid = Thread.currentThread().getId();
            InputStream input = in("POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 2147483647\r\n\r\nhi");
            long before = mx.getThreadAllocatedBytes(tid);
            HttpProtocolException e = T.throwsA(HttpProtocolException.class,
                    () -> HttpMessageParser.parseRequest(input, HttpLimits.DEFAULT, null));
            long allocated = mx.getThreadAllocatedBytes(tid) - before;
            T.eq(413, e.status(), "over the default limit");
            T.check(allocated < MB, "allocated " + allocated + " bytes");
        });
        T.test("HEAD response has no body, Content-Length kept on output", () -> {
            InputStream input = in("HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nXYZ");
            HttpMessage m = HttpMessageParser.parseResponse(input, HttpLimits.DEFAULT, "HEAD");
            T.eq(0, m.getBody().length, "HEAD body");
            T.eq(3, input.available(), "bytes after the head are not consumed");
            String wire = new String(m.toBytes(true), StandardCharsets.ISO_8859_1);
            T.check(wire.contains("Content-Length: 100\r\n"), "Content-Length kept: " + wire);
            T.check(wire.endsWith("\r\n\r\n"), "no body written: " + wire);
        });
        T.test("204 and 304 responses have no body", () -> {
            for (String raw : List.of("HTTP/1.1 204 No Content\r\nContent-Length: 5\r\n\r\n",
                    "HTTP/1.1 304 Not Modified\r\nTransfer-Encoding: chunked\r\n\r\n")) {
                InputStream input = in(raw + "XYZ");
                HttpMessage m = HttpMessageParser.parseResponse(input, HttpLimits.DEFAULT, "GET");
                T.eq(0, m.getBody().length, "no body for " + raw.substring(0, 12));
                T.eq(3, input.available(), "no bytes consumed for " + raw.substring(0, 12));
            }
        });
        T.test("1xx interim responses are skipped", () -> {
            HttpMessage m = HttpMessageParser.parseResponse(in(
                    "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 103 Early Hints\r\nLink: </a>\r\n\r\n"
                            + "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"), HttpLimits.DEFAULT, "GET");
            T.eq(200, m.getStatusCode(), "final status");
            T.eq("ok", m.getBodyAsString(), "final body");
        });
        T.test("1xx response that ends the stream gives 400", () -> {
            HttpProtocolException e = T.throwsA(HttpProtocolException.class, () -> HttpMessageParser.parseResponse(
                    in("HTTP/1.1 100 Continue\r\n\r\n"), HttpLimits.DEFAULT, "GET"));
            T.eq(400, e.status(), "no final response");
        });
        T.test("response without length or chunking is read to EOF", () -> {
            HttpMessage m = HttpMessageParser.parseResponse(
                    in("HTTP/1.0 200 OK\r\nServer: x\r\n\r\nhello world"), HttpLimits.DEFAULT, "GET");
            T.eq("hello world", m.getBodyAsString(), "read to EOF");
            T.eq(null, m.getHeader("Content-Length"), "no length header stored");
            String wire = new String(m.toBytes(), StandardCharsets.ISO_8859_1);
            T.check(wire.contains("Content-Length: 11\r\n"), "length written on output: " + wire);
        });
        T.test("Expect: 100-continue writes 100 Continue before the body is read", () -> {
            ByteArrayOutputStream sent = new ByteArrayOutputStream();
            InputStream head = in("POST / HTTP/1.1\r\nHost: a\r\nExpect: 100-continue\r\nContent-Length: 2\r\n\r\n");
            InputStream body = new InputStream() {
                private final byte[] data = bytes("hi");
                private int pos;

                @Override
                public int read() {
                    T.check(sent.size() > 0, "body read before 100 Continue was sent");
                    return pos < data.length ? data[pos++] & 0xFF : -1;
                }

                @Override
                public int read(byte[] b, int off, int len) {
                    if (len == 0) {
                        return 0;
                    }
                    int v = read();
                    if (v < 0) {
                        return -1;
                    }
                    b[off] = (byte) v;
                    return 1;
                }
            };
            HttpMessage m = HttpMessageParser.parseRequest(new SequenceInputStream(head, body), HttpLimits.DEFAULT, sent);
            T.eq("HTTP/1.1 100 Continue\r\n\r\n", sent.toString(StandardCharsets.ISO_8859_1), "interim response");
            T.eq("hi", m.getBodyAsString(), "body after 100 Continue");
        });
        T.test("no 100 Continue without Expect", () -> {
            ByteArrayOutputStream sent = new ByteArrayOutputStream();
            HttpMessage m = HttpMessageParser.parseRequest(
                    in("POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 2\r\n\r\nhi"), HttpLimits.DEFAULT, sent);
            T.eq(0, sent.size(), "nothing sent");
            T.eq("hi", m.getBodyAsString(), "body");
        });
    }

    private static void registerHeaders() {
        T.test("hop-by-hop headers and names listed in Connection are stripped", () -> {
            HttpMessage m = HttpMessageParser.parseRequest(in(
                    "GET / HTTP/1.1\r\nHost: a\r\nConnection: X-Secret, keep-alive\r\nX-Secret: s\r\n"
                            + "Keep-Alive: timeout=5\r\nProxy-Connection: keep-alive\r\nUpgrade: h2c\r\n"
                            + "TE: trailers\r\nX-Keep: 1\r\n\r\n"), HttpLimits.DEFAULT, null);
            m.stripHopByHop();
            T.eq(List.of("host", "x-keep"), new ArrayList<>(new TreeMap<>(m.getHeaders()).keySet()), "remaining");
        });
        T.test("stripHopByHop removes Transfer-Encoding set by a caller", () -> {
            HttpMessage m = HttpMessage.ok("x");
            m.addHeader("Transfer-Encoding", "chunked");
            m.stripHopByHop();
            T.eq(null, m.getHeader("Transfer-Encoding"), "removed");
        });
        T.test("repeated Set-Cookie survives parse and serialise", () -> {
            String raw = "HTTP/1.1 200 OK\r\nSet-Cookie: a=1; Path=/\r\nSet-Cookie: b=2\r\nContent-Length: 2\r\n\r\nok";
            HttpMessage m = HttpMessageParser.parseResponse(in(raw), HttpLimits.DEFAULT, "GET");
            T.eq(List.of("a=1; Path=/", "b=2"), m.getHeaders("set-cookie"), "parsed");
            String wire = new String(m.toBytes(), StandardCharsets.ISO_8859_1);
            T.check(wire.contains("Set-Cookie: a=1; Path=/\r\nSet-Cookie: b=2\r\n"), "serialised lines: " + wire);
            HttpMessage again = HttpMessageParser.parseResponse(in(wire), HttpLimits.DEFAULT, "GET");
            T.eq(List.of("a=1; Path=/", "b=2"), again.getHeaders("set-cookie"), "re-parsed");
            T.eq("ok", again.getBodyAsString(), "body after round trip");
        });
        T.test("setHeader rejects CR, LF and NUL in value and name", () -> {
            HttpMessage m = HttpMessage.ok("x");
            String[] values = {"a\r\nInjected: 1", "a\nb", "a\rb", "a\u0000b"};
            for (String v : values) {
                T.throwsA(IllegalArgumentException.class, () -> m.setHeader("X-A", v));
                T.throwsA(IllegalArgumentException.class, () -> m.addHeader("X-A", v));
            }
            T.throwsA(IllegalArgumentException.class, () -> m.setHeader("X\r\nInjected", "1"));
            T.throwsA(IllegalArgumentException.class, () -> m.setHeader("", "1"));
            T.eq(null, m.getHeader("Injected"), "no injected header");
            T.eq(null, m.getHeader("X-A"), "no partial header");
            T.eq("text/plain; charset=utf-8", m.getHeader("Content-Type"), "original header unchanged");
        });
        T.test("setHeader replaces every value and keeps the first position", () -> {
            HttpMessage m = HttpMessage.ok("x");
            m.addHeader("Set-Cookie", "a=1");
            m.addHeader("Set-Cookie", "b=2");
            m.setHeader("set-cookie", "c=3");
            T.eq(List.of("c=3"), m.getHeaders("Set-Cookie"), "replaced");
            T.eq("Content-Type", m.headerEntries().get(0).getKey(), "first position kept");
        });
        T.test("copy never changes the original", () -> {
            HttpMessage orig = HttpMessage.ok("x");
            HttpMessage c = orig.copy();
            c.setHeader("Content-Type", "text/html");
            c.addHeader("X-New", "1");
            c.removeHeader("Content-Length");
            T.eq("text/plain; charset=utf-8", orig.getHeader("Content-Type"), "original type");
            T.eq(null, orig.getHeader("X-New"), "original has no new header");
            T.eq("1", orig.getHeader("Content-Length"), "original keeps length");
        });
        T.test("header views are unmodifiable", () -> {
            HttpMessage m = HttpMessage.ok("x");
            T.throwsA(UnsupportedOperationException.class, () -> m.headerEntries().clear());
            T.throwsA(UnsupportedOperationException.class, () -> m.getHeaders().put("a", "b"));
        });
        T.test("toBytes does not change the message and drops Transfer-Encoding", () -> {
            HttpMessage m = HttpMessage.ok("hello");
            m.addHeader("Transfer-Encoding", "chunked");
            byte[] first = m.toBytes();
            byte[] second = m.toBytes();
            T.eq(first, second, "same bytes twice");
            String wire = new String(first, StandardCharsets.ISO_8859_1);
            T.check(!wire.toLowerCase().contains("transfer-encoding"), "no transfer-encoding: " + wire);
            T.check(wire.endsWith("\r\n\r\nhello"), "body after head: " + wire);
        });
        T.test("error responses carry the standard reasons", () -> {
            int[] statuses = {400, 408, 409, 413, 428, 429, 431, 500, 501, 502, 503, 504, 505};
            String[] reasons = {"Bad Request", "Request Timeout", "Conflict", "Payload Too Large", "Precondition Required",
                    "Too Many Requests", "Request Header Fields Too Large", "Internal Server Error", "Not Implemented",
                    "Bad Gateway", "Service Unavailable", "Gateway Timeout", "HTTP Version Not Supported"};
            for (int i = 0; i < statuses.length; i++) {
                HttpMessage m = HttpMessage.error(statuses[i], "detail");
                T.eq(statuses[i], m.getStatusCode(), "status");
                T.eq(reasons[i], m.getReasonPhrase(), "reason");
                String wire = new String(m.toBytes(), StandardCharsets.ISO_8859_1);
                T.check(wire.startsWith("HTTP/1.1 " + statuses[i] + " " + reasons[i] + "\r\n"), "start line: " + wire);
            }
            T.throwsA(IllegalArgumentException.class, () -> HttpMessage.error(302, "no"));
        });
    }

    private static void registerSocket() {
        T.test("slow-drip client gets 408 at the total deadline", 30_000, () -> {
            try (ServerSocket server = new ServerSocket(0, 5, InetAddress.getLoopbackAddress())) {
                Thread client = new Thread(() -> {
                    try (Socket s = new Socket(InetAddress.getLoopbackAddress(), server.getLocalPort())) {
                        OutputStream out = s.getOutputStream();
                        for (byte b : bytes("GET / HTTP/1.1\r\nHost: a\r\nX-Slow: ")) {
                            out.write(b);
                            out.flush();
                            Thread.sleep(20);
                        }
                        while (true) {
                            out.write('a');
                            out.flush();
                            Thread.sleep(20);
                        }
                    } catch (IOException | InterruptedException ignored) {
                        // the server closed the connection at the deadline
                    }
                }, "slow-drip-client");
                client.start();
                long budgetMs = 300;
                try (Socket accepted = server.accept()) {
                    long started = System.nanoTime();
                    HttpProtocolException e = T.throwsA(HttpProtocolException.class, () -> HttpMessageParser.parseRequest(
                            new DeadlineInputStream(accepted, started + budgetMs * 1_000_000L, 1000),
                            HttpLimits.DEFAULT, null));
                    long elapsedMs = (System.nanoTime() - started) / 1_000_000L;
                    T.eq(408, e.status(), "slow drip status");
                    T.check(elapsedMs >= budgetMs - 20 && elapsedMs < 5_000, "408 came after " + elapsedMs + " ms");
                }
                client.join(10_000);
                T.check(!client.isAlive(), "client thread stopped");
            }
        });
        T.test("silent client gets 408 at the per-read cap", 30_000, () -> {
            try (ServerSocket server = new ServerSocket(0, 5, InetAddress.getLoopbackAddress());
                 Socket client = new Socket(InetAddress.getLoopbackAddress(), server.getLocalPort());
                 Socket accepted = server.accept()) {
                T.check(client.isConnected(), "client connected and stays silent");
                HttpProtocolException e = T.throwsA(HttpProtocolException.class, () -> HttpMessageParser.parseRequest(
                        new DeadlineInputStream(accepted, System.nanoTime() + 60_000L * 1_000_000L, 200),
                        HttpLimits.DEFAULT, null));
                T.eq(408, e.status(), "idle client status");
            }
        });
    }

    private static void registerRandom() {
        T.test("random mutations: only a message, null, HttpProtocolException or IOException", 120_000, () -> {
            String[] seeds = {
                    "GET /a?b=c HTTP/1.1\r\nHost: example\r\nAccept: */*\r\n\r\n",
                    "POST /p HTTP/1.1\r\nHost: example\r\nContent-Length: 11\r\nContent-Type: text/plain\r\n\r\nhello world",
                    "PUT /c HTTP/1.1\r\nHost: example\r\nTransfer-Encoding: chunked\r\n\r\n5;ext=1\r\nhello\r\n6\r\n world\r\n0\r\nTrailer: x\r\n\r\n",
                    "HTTP/1.1 200 OK\r\nSet-Cookie: a=1\r\nSet-Cookie: b=2\r\nContent-Length: 4\r\n\r\nbody",
                    "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\n\r\n",
                    "HTTP/1.0 200 OK\r\nServer: x\r\n\r\nread until close",
                    "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 204 No Content\r\n\r\n",
            };
            byte[] interesting = {'\r', '\n', ' ', '\t', ':', ',', ';', '"', '\\', '0', '9', 'a', 'F', 'x', '-', '+', 'H', 0, (byte) 0x7F, (byte) 0xC3};
            Random rng = new Random(20261226L);
            int messages = 0;
            int nulls = 0;
            int ioErrors = 0;
            TreeMap<Integer, Integer> rejectsByStatus = new TreeMap<>();
            for (int i = 0; i < 20_000; i++) {
                byte[] input = bytes(seeds[rng.nextInt(seeds.length)]);
                int ops = 1 + rng.nextInt(4);
                for (int k = 0; k < ops; k++) {
                    input = mutate(input, rng, interesting);
                }
                String method = rng.nextBoolean() ? "GET" : "HEAD";
                int mode = i % 3;
                try {
                    HttpMessage m;
                    if (mode == 0) {
                        m = HttpMessageParser.parse(new ByteArrayInputStream(input), HttpLimits.DEFAULT);
                    } else if (mode == 1) {
                        m = HttpMessageParser.parseRequest(new ByteArrayInputStream(input), HttpLimits.DEFAULT,
                                new ByteArrayOutputStream());
                    } else {
                        m = HttpMessageParser.parseResponse(new ByteArrayInputStream(input), HttpLimits.DEFAULT, method);
                    }
                    if (m == null) {
                        nulls++;
                    } else {
                        m.toBytes();
                        messages++;
                    }
                } catch (HttpProtocolException e) {
                    T.check(allowedStatus(e.status()), "unexpected status " + e.status() + " for input " + hex(input));
                    rejectsByStatus.merge(e.status(), 1, Integer::sum);
                } catch (IOException e) {
                    ioErrors++;
                } catch (RuntimeException | Error e) {
                    throw new AssertionError("mutation " + i + " threw " + e + " for input " + hex(input), e);
                }
            }
            T.check(messages > 0, "no mutated input still parsed");
            T.check(rejectsByStatus.size() > 0, "no mutated input was rejected");
            System.out.println("      random: " + messages + " messages, " + nulls + " null, " + ioErrors
                    + " IOException, rejects by status " + rejectsByStatus);
        });
    }

    private static byte[] mutate(byte[] in, Random rng, byte[] interesting) {
        if (in.length == 0) {
            return new byte[] {interesting[rng.nextInt(interesting.length)]};
        }
        switch (rng.nextInt(5)) {
            case 0: {
                byte[] out = in.clone();
                out[rng.nextInt(out.length)] = rng.nextBoolean()
                        ? interesting[rng.nextInt(interesting.length)] : (byte) rng.nextInt(256);
                return out;
            }
            case 1: {
                int at = rng.nextInt(in.length);
                byte[] out = new byte[in.length - 1];
                System.arraycopy(in, 0, out, 0, at);
                System.arraycopy(in, at + 1, out, at, in.length - at - 1);
                return out;
            }
            case 2: {
                int at = rng.nextInt(in.length + 1);
                byte[] out = new byte[in.length + 1];
                System.arraycopy(in, 0, out, 0, at);
                out[at] = rng.nextBoolean() ? interesting[rng.nextInt(interesting.length)] : (byte) rng.nextInt(256);
                System.arraycopy(in, at, out, at + 1, in.length - at);
                return out;
            }
            case 3: {
                int from = rng.nextInt(in.length);
                int len = Math.min(in.length - from, 1 + rng.nextInt(16));
                byte[] out = new byte[in.length + len];
                System.arraycopy(in, 0, out, 0, from + len);
                System.arraycopy(in, from, out, from + len, in.length - from);
                return out;
            }
            default:
                return Arrays.copyOf(in, rng.nextInt(in.length + 1));
        }
    }

    private static HttpMessage parseMode(String mode, InputStream in, HttpLimits limits) throws IOException {
        return switch (mode) {
            case "request" -> HttpMessageParser.parseRequest(in, limits, null);
            case "response" -> HttpMessageParser.parseResponse(in, limits, "GET");
            case "any" -> HttpMessageParser.parse(in, limits);
            default -> throw new IllegalArgumentException(mode);
        };
    }

    private static InputStream in(String s) {
        return new ByteArrayInputStream(bytes(s));
    }

    private static InputStream oneByteAtATime(byte[] data) {
        return new InputStream() {
            private int pos;

            @Override
            public int read() {
                return pos < data.length ? data[pos++] & 0xFF : -1;
            }

            @Override
            public int read(byte[] b, int off, int len) {
                if (len == 0) {
                    return 0;
                }
                int v = read();
                if (v < 0) {
                    return -1;
                }
                b[off] = (byte) v;
                return 1;
            }
        };
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.ISO_8859_1);
    }

    private static byte[] concat(byte[]... parts) {
        int total = 0;
        for (byte[] p : parts) {
            total += p.length;
        }
        byte[] out = new byte[total];
        int at = 0;
        for (byte[] p : parts) {
            System.arraycopy(p, 0, out, at, p.length);
            at += p.length;
        }
        return out;
    }

    private static String hex(byte[] b) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < Math.min(b.length, 200); i++) {
            sb.append(String.format("%02x", b[i] & 0xFF));
        }
        return sb + (b.length > 200 ? "..." : "") + " (" + b.length + " bytes)";
    }
}
