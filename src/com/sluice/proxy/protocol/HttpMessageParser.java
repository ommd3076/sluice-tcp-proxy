package com.sluice.proxy.protocol;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Manual HTTP/1.1 stream parser operating directly on raw TCP InputStreams.
 * Reads CRLF-delimited start lines and headers, then reads exact Content-Length bytes.
 */
public final class HttpMessageParser {

    private static final int MAX_HEADER_BYTES = 16 * 1024;

    private HttpMessageParser() {
    }

    public static HttpMessage parse(InputStream in) throws IOException {
        String startLine = readLine(in);
        if (startLine == null || startLine.isEmpty()) {
            return null;
        }

        Map<String, String> headers = new LinkedHashMap<>();
        int totalHeaderBytes = startLine.length();
        while (true) {
            String line = readLine(in);
            if (line == null || line.isEmpty()) {
                break;
            }
            totalHeaderBytes += line.length();
            if (totalHeaderBytes > MAX_HEADER_BYTES) {
                throw new IOException("HTTP headers exceed maximum allowed size");
            }
            int colon = line.indexOf(':');
            if (colon > 0) {
                String key = line.substring(0, colon).trim().toLowerCase();
                String val = line.substring(colon + 1).trim();
                headers.put(key, val);
            }
        }

        int contentLength = 0;
        String clHeader = headers.get("content-length");
        if (clHeader != null) {
            try {
                contentLength = Math.max(0, Integer.parseInt(clHeader.trim()));
            } catch (NumberFormatException e) {
                throw new IOException("Invalid Content-Length: " + clHeader, e);
            }
        }

        byte[] body = new byte[contentLength];
        int readTotal = 0;
        while (readTotal < contentLength) {
            int n = in.read(body, readTotal, contentLength - readTotal);
            if (n == -1) {
                throw new IOException("Unexpected EOF while reading HTTP body");
            }
            readTotal += n;
        }

        return new HttpMessage(startLine, headers, body);
    }

    private static String readLine(InputStream in) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream(128);
        int b;
        while ((b = in.read()) != -1) {
            if (b == '\n') {
                break;
            }
            if (b != '\r') {
                buf.write(b);
            }
        }
        if (b == -1 && buf.size() == 0) {
            return null;
        }
        return buf.toString(StandardCharsets.ISO_8859_1);
    }
}
