import java.io.File;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpServer;

public class BackendTestSuite {

    private static int passed = 0;

    private static void assertTrue(boolean cond, String msg) {
        if (!cond) throw new AssertionError("Assertion failed: " + msg);
    }

    private static void assertEquals(Object expected, Object actual, String msg) {
        if (expected == null ? actual != null : !expected.equals(actual)) {
            throw new AssertionError(msg + " | expected=" + expected + ", actual=" + actual);
        }
    }

    private static File tempDbFile() throws Exception {
        File dir = Files.createTempDirectory("epigaea-test-").toFile();
        dir.deleteOnExit();
        return new File(dir, "test.db");
    }

    public static void main(String[] args) throws Exception {
        testSeedingAndAuth();
        testServersInvitesAndPermissions();
        testPersistenceAcrossRestart();
        testConcurrencyAndRaceConditions();
        testLiveHttpAndWebSocketFlow();
        testImageUploadAndMessageSizeGuard();
        testMessagingAndProfileEnhancements();
        System.out.println("ALL " + passed + " BACKEND TEST GROUPS PASSED!");
    }

    private static void testSeedingAndAuth() throws Exception {
        File dbFile = tempDbFile();
        try (DatabaseManager db = new DatabaseManager(dbFile.getAbsolutePath())) {
            Authentication auth = new Authentication(db, "SECRET-123");

            // Standard registration
            Authentication.AuthResult r1 = auth.register("Alice", "pass123", "");
            assertTrue(r1.success && r1.statusCode == 201, "Alice should register");
            assertTrue(!r1.session.isGlobalAdmin, "Alice should not be global admin");

            // Case-insensitive duplicate rejection
            Authentication.AuthResult dup = auth.register("alice", "other", "");
            assertTrue(!dup.success && dup.statusCode == 409, "Duplicate username must return 409");

            // Invalid username / empty password
            assertEquals(400, auth.register("a", "pass", "").statusCode, "Short username rejected");
            assertEquals(400, auth.register("Bad User!", "pass", "").statusCode, "Invalid chars rejected");
            assertEquals(400, auth.register("Bob", "", "").statusCode, "Empty password rejected");

            // Wrong admin secret rejected
            Authentication.AuthResult badAdmin = auth.register("Mallory", "pass", "WRONG");
            assertTrue(!badAdmin.success && badAdmin.statusCode == 403, "Wrong admin code must return 403");

            // Valid admin secret creates Global Admin
            Authentication.AuthResult adminReg = auth.register("RootAdmin", "rootpass", "SECRET-123");
            assertTrue(adminReg.success && adminReg.session.isGlobalAdmin, "Valid admin code creates global admin");

            // Login checks
            assertEquals(401, auth.login("Alice", "wrong").statusCode, "Wrong password rejected");
            Authentication.AuthResult loginOk = auth.login("Alice", "pass123");
            assertTrue(loginOk.success && loginOk.token != null, "Valid login returns token");
            assertTrue(auth.validateToken(loginOk.token) != null, "Token validates");
            assertTrue(auth.validateToken("bogus-token") == null, "Bogus token rejected");

            // Auto-joined default server
            List<DatabaseManager.ServerRecord> servers = db.getUserServers(r1.session.userId);
            assertEquals(1, servers.size(), "New user auto-joins default server");
            assertEquals("Epigaea Home", servers.get(0).name, "Default server name");
        }
        passed++;
        System.out.println("[PASS] testSeedingAndAuth");
    }

    private static void testServersInvitesAndPermissions() throws Exception {
        File dbFile = tempDbFile();
        try (DatabaseManager db = new DatabaseManager(dbFile.getAbsolutePath())) {
            Authentication auth = new Authentication(db, "SECRET-123");
            long aliceId = auth.register("Alice", "p1", "").session.userId;
            long bobId = auth.register("Bob", "p2", "").session.userId;
            long adminId = auth.register("SuperAdmin", "p3", "SECRET-123").session.userId;

            // Anyone can create a server
            DatabaseManager.ServerRecord srv = db.createServer(aliceId, "Gaming Hub");
            assertEquals("OWNER", srv.role, "Creator is OWNER");
            assertEquals(8, srv.inviteCode.length(), "8-char invite code");

            List<DatabaseManager.ChannelRecord> chs = db.getServerChannels(srv.id);
            assertEquals(2, chs.size(), "Default text + voice channel created");

            // Bob joins via invite code
            DatabaseManager.JoinServerResult j1 = db.joinServerByCode(bobId, srv.inviteCode.toLowerCase());
            assertTrue(j1.newlyJoined, "Bob newly joined");
            DatabaseManager.JoinServerResult j2 = db.joinServerByCode(bobId, srv.inviteCode);
            assertTrue(!j2.newlyJoined, "Re-joining is idempotent");

            // Invalid invite code
            boolean invalidThrew = false;
            try { db.joinServerByCode(bobId, "NOPE9999"); } catch (IllegalArgumentException e) { invalidThrew = true; }
            assertTrue(invalidThrew, "Invalid invite code throws");

            // Non-owner Bob cannot add/delete channels or regenerate invite
            boolean bobBlocked = false;
            try { db.createChannel(srv.id, bobId, "secret", "TEXT"); } catch (SecurityException e) { bobBlocked = true; }
            assertTrue(bobBlocked, "Non-owner blocked from creating channel");

            boolean bobRegenBlocked = false;
            try { db.regenerateInviteCode(srv.id, bobId); } catch (SecurityException e) { bobRegenBlocked = true; }
            assertTrue(bobRegenBlocked, "Non-owner blocked from regenerating invite");

            // Owner Alice can add/delete channels & regenerate invite
            DatabaseManager.ChannelRecord announcements = db.createChannel(srv.id, aliceId, "announcements", "TEXT");
            DatabaseManager.ChannelRecord lounge = db.createChannel(srv.id, aliceId, "Lounge", "VOICE");
            assertEquals(4, db.getServerChannels(srv.id).size(), "4 channels exist");

            // Duplicate channel name+type rejected, same name different type allowed
            boolean dupChan = false;
            try { db.createChannel(srv.id, aliceId, "announcements", "TEXT"); } catch (DatabaseManager.DuplicateChannelException e) { dupChan = true; }
            assertTrue(dupChan, "Duplicate channel rejected");
            db.createChannel(srv.id, aliceId, "announcements", "VOICE");

            // Global Admin can manage channels on any server (including Alice's & default)
            db.deleteChannel(srv.id, announcements.id, adminId);
            db.deleteChannel(srv.id, lounge.id, adminId);

            // Cannot delete last TEXT channel
            List<DatabaseManager.ChannelRecord> remaining = db.getServerChannels(srv.id);
            long lastTextId = remaining.stream().filter(c -> "TEXT".equals(c.type)).findFirst().get().id;
            boolean lastTextBlocked = false;
            try { db.deleteChannel(srv.id, lastTextId, aliceId); } catch (IllegalStateException e) { lastTextBlocked = true; }
            assertTrue(lastTextBlocked, "Cannot delete last text channel");

            // Invite regeneration invalidates old code
            String oldCode = srv.inviteCode;
            String newCode = db.regenerateInviteCode(srv.id, aliceId);
            assertTrue(!oldCode.equals(newCode), "New invite code differs");
            boolean oldCodeInvalid = false;
            try { db.joinServerByCode(adminId, oldCode); } catch (IllegalArgumentException e) { oldCodeInvalid = true; }
            assertTrue(oldCodeInvalid, "Old invite code invalidated");
            assertTrue(db.joinServerByCode(adminId, newCode).newlyJoined, "New invite code works");
        }
        passed++;
        System.out.println("[PASS] testServersInvitesAndPermissions");
    }

    private static void testPersistenceAcrossRestart() throws Exception {
        File dbFile = tempDbFile();
        long channelId;
        long aliceId;
        String savedToken;
        try (DatabaseManager db = new DatabaseManager(dbFile.getAbsolutePath())) {
            Authentication auth = new Authentication(db, "SECRET-123");
            aliceId = auth.register("Alice", "pw", "").session.userId;
            Authentication.AuthResult loginRes = auth.login("Alice", "pw");
            assertTrue(loginRes.success && loginRes.token != null, "Initial login succeeds");
            savedToken = loginRes.token;
            DatabaseManager.ServerRecord srv = db.createServer(aliceId, "PersistLand");
            channelId = db.getServerChannels(srv.id).stream().filter(c -> "TEXT".equals(c.type)).findFirst().get().id;
            db.saveMessage(channelId, aliceId, "Alice", "Hello 1");
            db.saveMessage(channelId, aliceId, "Alice", "Hello 2");
        }

        // Reopen DB file
        try (DatabaseManager db2 = new DatabaseManager(dbFile.getAbsolutePath())) {
            Authentication auth2 = new Authentication(db2, "SECRET-123");
            assertTrue(auth2.validateToken(savedToken) != null, "Session token persists across restart");
            assertTrue(auth2.login("Alice", "pw").success, "User persists across restart");
            List<DatabaseManager.MessageRecord> msgs = db2.getChannelMessages(channelId, aliceId, 50);
            assertEquals(2, msgs.size(), "Messages persist across restart");
            assertEquals("Hello 1", msgs.get(0).content, "Chronological order 1");
            assertEquals("Hello 2", msgs.get(1).content, "Chronological order 2");
        }
        passed++;
        System.out.println("[PASS] testPersistenceAcrossRestart");
    }

    private static void testConcurrencyAndRaceConditions() throws Exception {
        File dbFile = tempDbFile();
        try (DatabaseManager db = new DatabaseManager(dbFile.getAbsolutePath())) {
            Authentication auth = new Authentication(db, "SECRET-123");
            ExecutorService pool = Executors.newFixedThreadPool(12);

            // 6a: Concurrent duplicate registration race
            int regThreads = 10;
            CountDownLatch regLatch = new CountDownLatch(1);
            AtomicInteger regSuccess = new AtomicInteger();
            AtomicInteger regConflict = new AtomicInteger();
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < regThreads; i++) {
                futures.add(pool.submit(() -> {
                    regLatch.await();
                    Authentication.AuthResult res = auth.register("RaceUser", "pw", "");
                    if (res.success) regSuccess.incrementAndGet();
                    else if (res.statusCode == 409) regConflict.incrementAndGet();
                    return null;
                }));
            }
            regLatch.countDown();
            for (Future<?> f : futures) f.get(10, TimeUnit.SECONDS);
            assertEquals(1, regSuccess.get(), "Exactly 1 concurrent registration succeeds");
            assertEquals(regThreads - 1, regConflict.get(), "All others get 409 conflict");

            // 6b: Concurrent message writes (8 threads x 25 msgs = 200)
            long userId = db.findUserByUsername("RaceUser").id;
            DatabaseManager.ServerRecord srv = db.createServer(userId, "ConcurrencyServer");
            long chanId = db.getServerChannels(srv.id).stream().filter(c -> "TEXT".equals(c.type)).findFirst().get().id;

            int msgThreads = 8;
            int perThread = 25;
            CountDownLatch msgLatch = new CountDownLatch(1);
            futures.clear();
            for (int t = 0; t < msgThreads; t++) {
                final int tid = t;
                futures.add(pool.submit(() -> {
                    msgLatch.await();
                    for (int m = 0; m < perThread; m++) {
                        db.saveMessage(chanId, userId, "RaceUser", "T" + tid + "-M" + m);
                    }
                    return null;
                }));
            }
            msgLatch.countDown();
            for (Future<?> f : futures) f.get(15, TimeUnit.SECONDS);
            List<DatabaseManager.MessageRecord> allMsgs = db.getChannelMessages(chanId, userId, 300);
            assertEquals(msgThreads * perThread, allMsgs.size(), "All 200 concurrent messages saved");

            // 6c: Concurrent delete channel vs save message race
            DatabaseManager.ChannelRecord tempChan = db.createChannel(srv.id, userId, "ephemeral", "TEXT");
            CountDownLatch raceLatch = new CountDownLatch(1);
            Future<String> writer = pool.submit(() -> {
                raceLatch.await();
                for (int i = 0; i < 20; i++) {
                    try {
                        db.saveMessage(tempChan.id, userId, "RaceUser", "race-" + i);
                    } catch (IllegalArgumentException expectedAfterDelete) {
                        return "cleanly-rejected";
                    }
                }
                return "all-before-delete";
            });
            Future<String> deleter = pool.submit(() -> {
                raceLatch.await();
                db.deleteChannel(srv.id, tempChan.id, userId);
                return "deleted";
            });
            raceLatch.countDown();
            assertEquals("deleted", deleter.get(5, TimeUnit.SECONDS), "Channel deleted cleanly");
            String writerOutcome = writer.get(5, TimeUnit.SECONDS);
            assertTrue("cleanly-rejected".equals(writerOutcome) || "all-before-delete".equals(writerOutcome),
                    "Writer handled channel delete race cleanly");

            pool.shutdown();
        }
        passed++;
        System.out.println("[PASS] testConcurrencyAndRaceConditions");
    }

    private static void testLiveHttpAndWebSocketFlow() throws Exception {
        File dbFile = tempDbFile();
        int httpPort = 18082;
        int wsPort = 18081;

        try (DatabaseManager db = new DatabaseManager(dbFile.getAbsolutePath())) {
            Authentication auth = new Authentication(db, "SECRET-123");
            ServerState state = new ServerState(db, auth);

            HttpServer http = HttpServer.create(new InetSocketAddress(httpPort), 0);
            http.createContext("/api/login", new LoginHttpHandler(auth));
            http.createContext("/api/register", new RegisterHttpHandler(auth));
            http.setExecutor(Executors.newCachedThreadPool());
            http.start();

            ChatWebSocketServer ws = new ChatWebSocketServer(wsPort, state);
            ws.start();

            try {
                HttpClient client = HttpClient.newHttpClient();

                // Register Alice (standard) and AdminUser (global admin)
                HttpResponse<String> regAlice = client.send(HttpRequest.newBuilder()
                        .uri(URI.create("http://localhost:" + httpPort + "/api/register"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"username\":\"Alice\",\"password\":\"p1\"}"))
                        .build(), HttpResponse.BodyHandlers.ofString());
                assertEquals(201, regAlice.statusCode(), "HTTP register Alice");

                HttpResponse<String> regBob = client.send(HttpRequest.newBuilder()
                        .uri(URI.create("http://localhost:" + httpPort + "/api/register"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"username\":\"Bob\",\"password\":\"p2\"}"))
                        .build(), HttpResponse.BodyHandlers.ofString());
                assertEquals(201, regBob.statusCode(), "HTTP register Bob");

                // Login both
                String aliceToken = JsonParser.parseString(client.send(HttpRequest.newBuilder()
                        .uri(URI.create("http://localhost:" + httpPort + "/api/login"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"username\":\"Alice\",\"password\":\"p1\"}"))
                        .build(), HttpResponse.BodyHandlers.ofString()).body()).getAsJsonObject().get("token").getAsString();

                String bobToken = JsonParser.parseString(client.send(HttpRequest.newBuilder()
                        .uri(URI.create("http://localhost:" + httpPort + "/api/login"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"username\":\"Bob\",\"password\":\"p2\"}"))
                        .build(), HttpResponse.BodyHandlers.ofString()).body()).getAsJsonObject().get("token").getAsString();

                BlockingQueue<JsonObject> aliceMsgs = new LinkedBlockingQueue<>();
                BlockingQueue<JsonObject> bobMsgs = new LinkedBlockingQueue<>();

                WebSocketClient wsAlice = connectWs(wsPort, aliceMsgs);
                WebSocketClient wsBob = connectWs(wsPort, bobMsgs);

                // Unauthenticated chat rejected
                wsAlice.send("{\"type\":\"chat\",\"message\":\"unauth\"}");
                JsonObject err = waitForType(aliceMsgs, "error");
                assertEquals("Not authenticated", err.get("message").getAsString(), "Unauth rejected");

                // Authenticate both
                wsAlice.send("{\"type\":\"join\",\"token\":\"" + aliceToken + "\"}");
                JsonObject aliceInit = waitForType(aliceMsgs, "init");
                assertEquals("Alice", aliceInit.getAsJsonObject("user").get("username").getAsString(), "Alice init");

                wsBob.send("{\"type\":\"join\",\"token\":\"" + bobToken + "\"}");
                waitForType(bobMsgs, "init");

                // Alice creates a server
                wsAlice.send("{\"type\":\"create-server\",\"name\":\"Live Room\"}");
                JsonObject srvState = waitForType(aliceMsgs, "server-state");
                long newServerId = srvState.getAsJsonObject("server").get("id").getAsLong();
                String inviteCode = srvState.getAsJsonObject("server").get("inviteCode").getAsString();
                long textChanId = srvState.getAsJsonArray("channels").get(0).getAsJsonObject().get("id").getAsLong();

                // Bob joins via invite code
                wsBob.send("{\"type\":\"join-server\",\"inviteCode\":\"" + inviteCode + "\"}");
                JsonObject bobJoined = waitForType(bobMsgs, "server-state");
                assertEquals(newServerId, bobJoined.getAsJsonObject("server").get("id").getAsLong(), "Bob joined server");

                // Alice sends a message, Bob receives it
                wsAlice.send("{\"type\":\"chat\",\"channelId\":" + textChanId + ",\"message\":\"Hi Bob!\"}");
                JsonObject bobChat = waitForType(bobMsgs, "chat");
                assertEquals("Hi Bob!", bobChat.get("message").getAsString(), "Bob received chat");

                // Bob (non-owner) tries to create a channel -> rejected
                wsBob.send("{\"type\":\"create-channel\",\"serverId\":" + newServerId + ",\"name\":\"hack\",\"channelType\":\"TEXT\"}");
                JsonObject bobErr = waitForType(bobMsgs, "error");
                assertTrue(bobErr.get("message").getAsString().contains("owner"), "Non-owner channel create rejected");

                // Alice (owner) creates a text channel -> both get server-updated
                wsAlice.send("{\"type\":\"create-channel\",\"serverId\":" + newServerId + ",\"name\":\"dev\",\"channelType\":\"TEXT\"}");
                JsonObject updated = waitForType(bobMsgs, "server-updated");
                JsonArray chs = updated.getAsJsonArray("channels");
                assertTrue(chs.size() == 3, "Bob sees 3 channels after owner adds dev");

                // Alice invites Bob to the default Voice channel -> Bob receives vc-invite, Bob declines -> Alice receives vc-invite-declined
                long voiceChId = -1;
                for (int i = 0; i < chs.size(); i++) {
                    JsonObject c = chs.get(i).getAsJsonObject();
                    if ("VOICE".equals(c.get("type").getAsString())) {
                        voiceChId = c.get("id").getAsLong();
                        break;
                    }
                }
                assertTrue(voiceChId != -1, "Voice channel exists");
                wsAlice.send("{\"type\":\"vc-invite\",\"target\":\"Bob\",\"channelId\":" + voiceChId + "}");
                JsonObject vcInv = waitForType(bobMsgs, "vc-invite");
                assertEquals("Alice", vcInv.get("from").getAsString(), "Bob receives VC invite from Alice");
                wsBob.send("{\"type\":\"vc-invite-decline\",\"to\":\"Alice\",\"channelId\":" + voiceChId + "}");
                JsonObject vcDec = waitForType(aliceMsgs, "vc-invite-declined");
                assertEquals("Bob", vcDec.get("from").getAsString(), "Alice receives VC invite decline from Bob");

                wsAlice.closeBlocking();
                wsBob.closeBlocking();
            } finally {
                ws.stop(500);
                http.stop(0);
            }
        }
        passed++;
        System.out.println("[PASS] testLiveHttpAndWebSocketFlow");
    }

    private static WebSocketClient connectWs(int port, BlockingQueue<JsonObject> queue) throws Exception {
        WebSocketClient client = new WebSocketClient(URI.create("ws://localhost:" + port)) {
            @Override public void onOpen(ServerHandshake handshakedata) {}
            @Override public void onMessage(String message) {
                queue.offer(JsonParser.parseString(message).getAsJsonObject());
            }
            @Override public void onClose(int code, String reason, boolean remote) {}
            @Override public void onError(Exception ex) {}
        };
        assertTrue(client.connectBlocking(5, TimeUnit.SECONDS), "WS connected");
        return client;
    }

    private static JsonObject waitForType(BlockingQueue<JsonObject> queue, String type) throws Exception {
        long deadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < deadline) {
            JsonObject msg = queue.poll(500, TimeUnit.MILLISECONDS);
            if (msg != null && type.equals(msg.get("type").getAsString())) {
                return msg;
            }
        }
        throw new AssertionError("Timed out waiting for WS message type: " + type);
    }

    private static void testImageUploadAndMessageSizeGuard() throws Exception {
        File dbFile = tempDbFile();
        java.nio.file.Path uploadDir = Files.createTempDirectory("epigaea-uploads-");
        uploadDir.toFile().deleteOnExit();

        try (DatabaseManager db = new DatabaseManager(dbFile.getAbsolutePath())) {
            Authentication auth = new Authentication(db, "SECRET-123");
            Authentication.AuthResult alice = auth.register("Alice", "pass123", "");
            assertTrue(alice.success, "Alice registered");
            Authentication.AuthResult aliceLogin = auth.login("Alice", "pass123");
            assertTrue(aliceLogin.success && aliceLogin.token != null, "Alice logged in");

            // 1. Message size guard
            long defaultServerId = db.getUserServers(alice.session.userId).get(0).id;
            long channelId = db.getServerChannels(defaultServerId).get(0).id;
            String oversized = "a".repeat(DatabaseManager.MAX_MESSAGE_LENGTH + 1);
            boolean threw = false;
            try {
                db.saveMessage(channelId, alice.session.userId, "Alice", oversized);
            } catch (IllegalArgumentException e) {
                threw = true;
            }
            assertTrue(threw, "Oversized message rejected");

            // 2. Live HTTP upload & serving
            HttpServer http = HttpServer.create(new InetSocketAddress(0), 0);
            int port = http.getAddress().getPort();
            UploadHttpHandler uploadHandler = new UploadHttpHandler(auth, uploadDir);
            http.createContext("/api/upload", uploadHandler);
            http.createContext("/api/uploads/", uploadHandler);
            http.start();

            try {
                HttpClient client = HttpClient.newHttpClient();
                String pngB64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";
                String validBody = "{\"dataUrl\":\"data:image/png;base64," + pngB64 + "\"}";

                // Unauthenticated upload rejected
                HttpResponse<String> unauth = client.send(HttpRequest.newBuilder()
                        .uri(URI.create("http://localhost:" + port + "/api/upload"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(validBody))
                        .build(), HttpResponse.BodyHandlers.ofString());
                assertEquals(401, unauth.statusCode(), "Unauthenticated upload rejected");

                // Spoofed magic bytes rejected
                String spoofBody = "{\"dataUrl\":\"data:image/png;base64,aGVsbG8=\"}";
                HttpResponse<String> spoof = client.send(HttpRequest.newBuilder()
                        .uri(URI.create("http://localhost:" + port + "/api/upload"))
                        .header("Content-Type", "application/json")
                        .header("Authorization", "Bearer " + aliceLogin.token)
                        .POST(HttpRequest.BodyPublishers.ofString(spoofBody))
                        .build(), HttpResponse.BodyHandlers.ofString());
                assertEquals(400, spoof.statusCode(), "Spoofed image bytes rejected");

                // Valid upload succeeds
                HttpResponse<String> ok = client.send(HttpRequest.newBuilder()
                        .uri(URI.create("http://localhost:" + port + "/api/upload"))
                        .header("Content-Type", "application/json")
                        .header("Authorization", "Bearer " + aliceLogin.token)
                        .POST(HttpRequest.BodyPublishers.ofString(validBody))
                        .build(), HttpResponse.BodyHandlers.ofString());
                assertEquals(201, ok.statusCode(), "Valid upload returns 201");
                JsonObject json = JsonParser.parseString(ok.body()).getAsJsonObject();
                String url = json.get("url").getAsString();
                assertTrue(url.startsWith("/api/uploads/") && url.endsWith(".png"), "Upload URL format");

                // Serve uploaded image
                HttpResponse<byte[]> fetched = client.send(HttpRequest.newBuilder()
                        .uri(URI.create("http://localhost:" + port + url))
                        .GET()
                        .build(), HttpResponse.BodyHandlers.ofByteArray());
                assertEquals(200, fetched.statusCode(), "Uploaded image served with 200");
                assertEquals("image/png", fetched.headers().firstValue("Content-Type").orElse(""), "PNG content-type");
                assertEquals("nosniff", fetched.headers().firstValue("X-Content-Type-Options").orElse(""), "nosniff header");

                // Path traversal rejected
                HttpResponse<String> trav = client.send(HttpRequest.newBuilder()
                        .uri(URI.create("http://localhost:" + port + "/api/uploads/..%2Ftest.png"))
                        .GET()
                        .build(), HttpResponse.BodyHandlers.ofString());
                assertEquals(400, trav.statusCode(), "Invalid filename rejected");
            } finally {
                http.stop(0);
            }
        }
        passed++;
        System.out.println("[PASS] testImageUploadAndMessageSizeGuard");
    }

    private static void testMessagingAndProfileEnhancements() throws Exception {
        File dbFile = tempDbFile();
        try (DatabaseManager db = new DatabaseManager(dbFile.getAbsolutePath())) {
            Authentication auth = new Authentication(db, "SECRET-123");
            Authentication.AuthResult alice = auth.register("Alice", "pass123", "");
            Authentication.AuthResult bob = auth.register("Bob", "pass123", "");
            Authentication.AuthResult admin = auth.register("Admin", "pass123", "SECRET-123");
            assertTrue(alice.success && bob.success && admin.success, "Users registered");

            long aliceId = alice.session.userId;
            long bobId = bob.session.userId;
            long adminId = admin.session.userId;

            // Alice creates a server and Bob joins it
            DatabaseManager.ServerRecord srv = db.createServer(aliceId, "Enhancement Hub");
            db.joinServerByCode(bobId, srv.inviteCode);
            long textChId = db.getServerChannels(srv.id).get(0).id;

            // 1. User Profile update & validation
            DatabaseManager.UserRecord updatedAlice = db.updateUserProfile(aliceId, "/api/uploads/avatar1.png", "Hello world!");
            assertEquals("/api/uploads/avatar1.png", updatedAlice.avatarUrl, "Avatar saved");
            assertEquals("Hello world!", updatedAlice.bio, "Bio saved");
            boolean badBio = false;
            try { db.updateUserProfile(aliceId, null, "x".repeat(301)); } catch (IllegalArgumentException e) { badBio = true; }
            assertTrue(badBio, "Overlong bio rejected");

            // 2. Edit message + See Original (multiple edits preserve originalContent)
            DatabaseManager.MessageRecord m1 = db.saveMessage(textChId, aliceId, "Alice", "Original text");
            DatabaseManager.MessageRecord m1Edit1 = db.editMessage(m1.id, aliceId, "First edit");
            assertEquals("First edit", m1Edit1.content, "First edit updated content");
            assertEquals("Original text", m1Edit1.originalContent, "First edit preserved original");
            assertTrue(m1Edit1.editedAt != null, "editedAt set");

            DatabaseManager.MessageRecord m1Edit2 = db.editMessage(m1.id, aliceId, "Second edit");
            assertEquals("Second edit", m1Edit2.content, "Second edit updated content");
            assertEquals("Original text", m1Edit2.originalContent, "Second edit still preserves very first original");

            boolean nonAuthorEdit = false;
            try { db.editMessage(m1.id, bobId, "Hacked"); } catch (SecurityException e) { nonAuthorEdit = true; }
            assertTrue(nonAuthorEdit, "Non-author edit rejected");

            // 3. Reply with & without mention + delete parent fallback
            DatabaseManager.MessageRecord r1 = db.saveMessage(textChId, bobId, "Bob", "Replying with mention", m1.id, true);
            assertEquals(m1.id, r1.replyToId, "Reply linked to parent");
            assertTrue(r1.replyMention, "Reply mention flag preserved");
            assertEquals("Alice", r1.replyToUsername, "Reply parent username loaded");

            DatabaseManager.MessageRecord m2 = db.saveMessage(textChId, bobId, "Bob", "Bob msg for admin delete");
            // Non-admin Bob cannot delete Alice's message
            boolean nonAdminDel = false;
            try { db.deleteMessage(m1.id, bobId); } catch (SecurityException e) { nonAdminDel = true; }
            assertTrue(nonAdminDel, "Regular member cannot delete another user's message");

            // Global Admin can delete Bob's message; Server Owner (Alice) can delete her own or Bob's
            db.deleteMessage(m2.id, adminId);
            db.deleteMessage(m1.id, aliceId);
            List<DatabaseManager.MessageRecord> afterDel = db.getChannelMessages(textChId, bobId, 50);
            assertEquals(1, afterDel.size(), "Only reply r1 remains");
            assertTrue(afterDel.get(0).replyToDeleted, "Child reply marks deleted parent");

            // 4. Read receipts & unread counts
            DatabaseManager.MessageRecord m3 = db.saveMessage(textChId, aliceId, "Alice", "Unread for Bob");
            assertEquals(1, db.getUnreadCountsForServer(srv.id, bobId).get(textChId).intValue(), "Bob has 1 unread (m3)");
            assertEquals(1, db.getUnreadCountsForServer(srv.id, aliceId).get(textChId).intValue(), "Alice has 1 unread (r1 from Bob, excludes own m3)");
            db.markChannelRead(textChId, bobId, m3.id);
            db.markChannelRead(textChId, bobId, r1.id); // older ID must not regress watermark
            db.markChannelRead(textChId, aliceId, m3.id);
            List<DatabaseManager.ReadReceiptRecord> receipts = db.getChannelReadReceipts(textChId);
            assertEquals(2, receipts.size(), "2 receipts in channel");
            DatabaseManager.ReadReceiptRecord bobReceipt = receipts.stream().filter(r -> r.userId == bobId).findFirst().orElseThrow();
            assertEquals(m3.id, bobReceipt.lastReadMessageId, "Watermark did not regress");
            assertEquals(0, db.getUnreadCountsForServer(srv.id, bobId).get(textChId).intValue(), "Unread cleared after markChannelRead");
            assertEquals(0, db.getUnreadCountsForServer(srv.id, aliceId).get(textChId).intValue(), "Alice unread cleared");

            // 5. Emoji reactions & Pinning
            DatabaseManager.ReactionUpdateResult rxAdd = db.toggleReaction(m3.id, bobId, "Bob", "👍");
            assertEquals(1, rxAdd.reactions.size(), "1 reaction added");
            DatabaseManager.ReactionUpdateResult rxRem = db.toggleReaction(m3.id, bobId, "Bob", "👍");
            assertEquals(0, rxRem.reactions.size(), "Reaction toggled off");

            boolean nonAdminPin = false;
            try { db.setMessagePinned(m3.id, bobId, "Bob", true); } catch (SecurityException e) { nonAdminPin = true; }
            assertTrue(nonAdminPin, "Non-admin cannot pin");
            DatabaseManager.MessageRecord pinned = db.setMessagePinned(m3.id, aliceId, "Alice", true);
            assertTrue(pinned.isPinned, "Owner pinned message");
            assertEquals(1, db.getPinnedMessages(textChId, bobId).size(), "Pinned message returned");

            // 6. Live WebSocket broadcasts for new message types
            Authentication.AuthResult aliceLogin = auth.login("Alice", "pass123");
            Authentication.AuthResult bobLogin = auth.login("Bob", "pass123");
            ServerState state = new ServerState(db, auth);
            ChatWebSocketServer ws = new ChatWebSocketServer(0, state);
            ws.start();
            long deadline = System.currentTimeMillis() + 5000;
            while (ws.getPort() <= 0 && System.currentTimeMillis() < deadline) Thread.sleep(20);
            int wsPort = ws.getPort();

            try {
                BlockingQueue<JsonObject> aliceQ = new LinkedBlockingQueue<>();
                BlockingQueue<JsonObject> bobQ = new LinkedBlockingQueue<>();
                WebSocketClient wsAlice = connectWs(wsPort, aliceQ);
                WebSocketClient wsBob = connectWs(wsPort, bobQ);

                wsAlice.send("{\"type\":\"join\",\"token\":\"" + aliceLogin.token + "\"}");
                wsBob.send("{\"type\":\"join\",\"token\":\"" + bobLogin.token + "\"}");
                waitForType(aliceQ, "init");
                waitForType(bobQ, "init");

                wsAlice.send("{\"type\":\"select-server\",\"serverId\":" + srv.id + "}");
                wsBob.send("{\"type\":\"select-server\",\"serverId\":" + srv.id + "}");
                waitForType(aliceQ, "server-state");
                waitForType(bobQ, "server-state");

                wsAlice.send("{\"type\":\"typing\",\"channelId\":" + textChId + ",\"isTyping\":true}");
                JsonObject typingMsg = waitForType(bobQ, "typing");
                assertEquals("Alice", typingMsg.get("username").getAsString(), "Bob sees Alice typing");

                wsAlice.send("{\"type\":\"edit-message\",\"messageId\":" + m3.id + ",\"message\":\"Edited via WS\"}");
                JsonObject editedMsg = waitForType(bobQ, "message-edited");
                assertEquals("Edited via WS", editedMsg.getAsJsonObject("message").get("message").getAsString(), "Bob receives edit");

                wsBob.send("{\"type\":\"toggle-reaction\",\"messageId\":" + m3.id + ",\"emoji\":\"🔥\"}");
                JsonObject rxMsg = waitForType(aliceQ, "reaction-updated");
                assertEquals(1, rxMsg.getAsJsonArray("reactions").size(), "Alice receives reaction");

                wsAlice.send("{\"type\":\"update-profile\",\"avatarUrl\":\"/api/uploads/new.png\",\"bio\":\"Updated bio\"}");
                JsonObject profMsg = waitForType(bobQ, "profile-updated");
                assertEquals("Updated bio", profMsg.get("bio").getAsString(), "Bob receives profile update");

                wsAlice.send("{\"type\":\"delete-message\",\"messageId\":" + m3.id + "}");
                JsonObject delMsg = waitForType(bobQ, "message-deleted");
                assertEquals(m3.id, delMsg.get("messageId").getAsLong(), "Bob receives delete");

                wsAlice.closeBlocking();
                wsBob.closeBlocking();
            } finally {
                ws.stop(500);
            }
        }
        passed++;
        System.out.println("[PASS] testMessagingAndProfileEnhancements");
    }
}
