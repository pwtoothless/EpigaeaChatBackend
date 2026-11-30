import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Base64;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;

/**
 * HTTP handler for authenticated image uploads (POST /api/upload)
 * and static serving of uploaded images (GET /api/uploads/<filename>).
 */
public class UploadHttpHandler implements HttpHandler {

    public static final int MAX_RAW_BODY_BYTES = 5 * 1024 * 1024;
    public static final int MAX_IMAGE_BYTES = 3 * 1024 * 1024;

    private static final Pattern DATA_URL_PATTERN = Pattern.compile(
            "^data:image/(png|jpeg|jpg|gif|webp|avif);base64,([A-Za-z0-9+/=]+)$",
            Pattern.CASE_INSENSITIVE);
    private static final Pattern SAFE_FILENAME_PATTERN = Pattern.compile(
            "^[a-zA-Z0-9_-]+\\.(png|jpg|jpeg|gif|webp|avif)$");

    private static final Map<String, String> EXT_TO_CONTENT_TYPE = Map.of(
            "png", "image/png",
            "jpg", "image/jpeg",
            "jpeg", "image/jpeg",
            "gif", "image/gif",
            "webp", "image/webp",
            "avif", "image/avif"
    );

    private final Authentication auth;
    private final Path uploadDir;

    public UploadHttpHandler(Authentication auth) throws IOException {
        this(auth, resolveDefaultUploadDir());
    }

    public UploadHttpHandler(Authentication auth, Path uploadDir) throws IOException {
        this.auth = auth;
        this.uploadDir = uploadDir.toAbsolutePath().normalize();
        Files.createDirectories(this.uploadDir);
    }

    private static Path resolveDefaultUploadDir() {
        String envDir = System.getenv("UPLOAD_DIR");
        if (envDir != null && !envDir.isBlank()) {
            return Paths.get(envDir.trim());
        }
        String dbPath = System.getenv("DB_PATH");
        if (dbPath != null && !dbPath.isBlank()) {
            Path parent = Paths.get(dbPath.trim()).toAbsolutePath().getParent();
            if (parent != null) {
                return parent.resolve("uploads");
            }
        }
        return Paths.get("./data/uploads");
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        HttpHelper.addCorsHeaders(exchange);

        if ("OPTIONS".equalsIgnoreCase(exchange.getRequestMethod())) {
            exchange.sendResponseHeaders(204, -1);
            return;
        }

        String path = exchange.getRequestURI().getPath();
        if ("/api/upload".equals(path)) {
            handleUpload(exchange);
        } else if (path != null && path.startsWith("/api/uploads/")) {
            handleServe(exchange, path.substring("/api/uploads/".length()));
        } else {
            HttpHelper.sendError(exchange, 404, "Not found");
        }
    }

    private void handleUpload(HttpExchange exchange) throws IOException {
        if (!"POST".equalsIgnoreCase(exchange.getRequestMethod())) {
            exchange.sendResponseHeaders(405, -1);
            return;
        }

        String authHeader = exchange.getRequestHeaders().getFirst("Authorization");
        String token = null;
        if (authHeader != null && authHeader.regionMatches(true, 0, "Bearer ", 0, 7)) {
            token = authHeader.substring(7).trim();
        }
        Authentication.SessionInfo session = auth.validateToken(token);
        if (session == null) {
            HttpHelper.sendError(exchange, 401, "Unauthorized");
            return;
        }

        byte[] rawBytes;
        try (InputStream is = exchange.getRequestBody()) {
            rawBytes = is.readNBytes(MAX_RAW_BODY_BYTES + 1);
        }
        if (rawBytes.length > MAX_RAW_BODY_BYTES) {
            HttpHelper.sendError(exchange, 413, "Upload payload too large");
            return;
        }

        String dataUrl;
        try {
            String body = new String(rawBytes, StandardCharsets.UTF_8);
            JsonObject json = JsonParser.parseString(body).getAsJsonObject();
            dataUrl = json.has("dataUrl") && !json.get("dataUrl").isJsonNull()
                    ? json.get("dataUrl").getAsString().trim() : null;
        } catch (Exception e) {
            HttpHelper.sendError(exchange, 400, "Invalid JSON request");
            return;
        }

        if (dataUrl == null) {
            HttpHelper.sendError(exchange, 400, "Missing dataUrl");
            return;
        }

        Matcher matcher = DATA_URL_PATTERN.matcher(dataUrl);
        if (!matcher.matches()) {
            HttpHelper.sendError(exchange, 400, "Unsupported image format");
            return;
        }

        String rawExt = matcher.group(1).toLowerCase();
        String ext = "jpeg".equals(rawExt) ? "jpg" : rawExt;
        byte[] imageBytes;
        try {
            imageBytes = Base64.getDecoder().decode(matcher.group(2));
        } catch (IllegalArgumentException e) {
            HttpHelper.sendError(exchange, 400, "Invalid base64 image data");
            return;
        }

        if (imageBytes.length == 0 || imageBytes.length > MAX_IMAGE_BYTES) {
            HttpHelper.sendError(exchange, 400, "Image size out of allowed bounds");
            return;
        }

        if (!matchesMagicBytes(ext, imageBytes)) {
            HttpHelper.sendError(exchange, 400, "Image bytes do not match declared format");
            return;
        }

        String filename = UUID.randomUUID().toString().replace("-", "") + "." + ext;
        Path target = uploadDir.resolve(filename).normalize();
        if (!target.startsWith(uploadDir)) {
            HttpHelper.sendError(exchange, 400, "Invalid filename");
            return;
        }

        Files.write(target, imageBytes);

        JsonObject resp = new JsonObject();
        resp.addProperty("success", true);
        resp.addProperty("url", "/api/uploads/" + filename);
        resp.addProperty("filename", filename);
        resp.addProperty("size", imageBytes.length);
        HttpHelper.sendJson(exchange, 201, resp);
    }

    private void handleServe(HttpExchange exchange, String filename) throws IOException {
        if (!"GET".equalsIgnoreCase(exchange.getRequestMethod()) && !"HEAD".equalsIgnoreCase(exchange.getRequestMethod())) {
            exchange.sendResponseHeaders(405, -1);
            return;
        }
        if (filename == null || !SAFE_FILENAME_PATTERN.matcher(filename).matches()) {
            HttpHelper.sendError(exchange, 400, "Invalid filename");
            return;
        }

        Path file = uploadDir.resolve(filename).normalize();
        if (!file.startsWith(uploadDir) || !Files.isRegularFile(file)) {
            HttpHelper.sendError(exchange, 404, "Image not found");
            return;
        }

        String ext = filename.substring(filename.lastIndexOf('.') + 1).toLowerCase();
        String contentType = EXT_TO_CONTENT_TYPE.getOrDefault(ext, "application/octet-stream");

        byte[] bytes = Files.readAllBytes(file);
        exchange.getResponseHeaders().set("Content-Type", contentType);
        exchange.getResponseHeaders().set("X-Content-Type-Options", "nosniff");
        exchange.getResponseHeaders().set("Cache-Control", "public, max-age=31536000, immutable");

        if ("HEAD".equalsIgnoreCase(exchange.getRequestMethod())) {
            exchange.sendResponseHeaders(200, -1);
            return;
        }

        exchange.sendResponseHeaders(200, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static boolean matchesMagicBytes(String ext, byte[] b) {
        return switch (ext) {
            case "png" -> b.length >= 8
                    && (b[0] & 0xFF) == 0x89 && b[1] == 0x50 && b[2] == 0x4E && b[3] == 0x47
                    && b[4] == 0x0D && b[5] == 0x0A && b[6] == 0x1A && b[7] == 0x0A;
            case "jpg" -> b.length >= 3
                    && (b[0] & 0xFF) == 0xFF && (b[1] & 0xFF) == 0xD8 && (b[2] & 0xFF) == 0xFF;
            case "gif" -> b.length >= 6
                    && b[0] == 'G' && b[1] == 'I' && b[2] == 'F' && b[3] == '8'
                    && (b[4] == '7' || b[4] == '9') && b[5] == 'a';
            case "webp" -> b.length >= 12
                    && b[0] == 'R' && b[1] == 'I' && b[2] == 'F' && b[3] == 'F'
                    && b[8] == 'W' && b[9] == 'E' && b[10] == 'B' && b[11] == 'P';
            case "avif" -> b.length >= 12
                    && b[4] == 'f' && b[5] == 't' && b[6] == 'y' && b[7] == 'p';
            default -> false;
        };
    }
}
