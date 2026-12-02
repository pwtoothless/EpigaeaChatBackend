import java.io.File;
import java.security.SecureRandom;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Thread-safe SQLite persistence manager for users, servers, channels,
 * memberships, invite codes, and message history.
 */
public class DatabaseManager implements AutoCloseable {

    private static final String INVITE_CHARS = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
    private static final int INVITE_LENGTH = 8;
    public static final int MAX_MESSAGE_LENGTH = 1_500_000;
    private static final SecureRandom RANDOM = new SecureRandom();

    private final String dbPath;
    private final Object dbLock = new Object();
    private Connection conn;

    public static class DuplicateUsernameException extends Exception {
        public DuplicateUsernameException(String message) { super(message); }
    }

    public static class DuplicateChannelException extends Exception {
        public DuplicateChannelException(String message) { super(message); }
    }

    public static class UserRecord {
        public final long id;
        public final String username;
        public final String passwordHash;
        public final String passwordSalt;
        public final boolean isGlobalAdmin;
        public final long createdAt;
        public final String avatarUrl;
        public final String bio;

        public UserRecord(long id, String username, String passwordHash, String passwordSalt, boolean isGlobalAdmin, long createdAt) {
            this(id, username, passwordHash, passwordSalt, isGlobalAdmin, createdAt, null, "");
        }

        public UserRecord(long id, String username, String passwordHash, String passwordSalt, boolean isGlobalAdmin, long createdAt, String avatarUrl, String bio) {
            this.id = id;
            this.username = username;
            this.passwordHash = passwordHash;
            this.passwordSalt = passwordSalt;
            this.isGlobalAdmin = isGlobalAdmin;
            this.createdAt = createdAt;
            this.avatarUrl = avatarUrl;
            this.bio = bio != null ? bio : "";
        }
    }

    public static class ServerRecord {
        public final long id;
        public final String name;
        public final Long ownerId;
        public final String inviteCode;
        public final boolean isDefault;
        public final long createdAt;
        public final String role;

        public ServerRecord(long id, String name, Long ownerId, String inviteCode, boolean isDefault, long createdAt, String role) {
            this.id = id;
            this.name = name;
            this.ownerId = ownerId;
            this.inviteCode = inviteCode;
            this.isDefault = isDefault;
            this.createdAt = createdAt;
            this.role = role;
        }
    }

    public static class ChannelRecord {
        public final long id;
        public final long serverId;
        public final String name;
        public final String type;
        public final long createdAt;

        public ChannelRecord(long id, long serverId, String name, String type, long createdAt) {
            this.id = id;
            this.serverId = serverId;
            this.name = name;
            this.type = type;
            this.createdAt = createdAt;
        }
    }

    public static class ReactionRecord {
        public final String emoji;
        public final List<String> users;

        public ReactionRecord(String emoji, List<String> users) {
            this.emoji = emoji;
            this.users = users;
        }
    }

    public static class ReadReceiptRecord {
        public final long channelId;
        public final long userId;
        public final String username;
        public final String avatarUrl;
        public final long lastReadMessageId;
        public final long readAt;

        public ReadReceiptRecord(long channelId, long userId, String username, String avatarUrl, long lastReadMessageId, long readAt) {
            this.channelId = channelId;
            this.userId = userId;
            this.username = username;
            this.avatarUrl = avatarUrl;
            this.lastReadMessageId = lastReadMessageId;
            this.readAt = readAt;
        }
    }

    public static class DeletedMessageInfo {
        public final long messageId;
        public final long channelId;
        public final long serverId;

        public DeletedMessageInfo(long messageId, long channelId, long serverId) {
            this.messageId = messageId;
            this.channelId = channelId;
            this.serverId = serverId;
        }
    }

    public static class ReactionUpdateResult {
        public final long messageId;
        public final long channelId;
        public final long serverId;
        public final List<ReactionRecord> reactions;

        public ReactionUpdateResult(long messageId, long channelId, long serverId, List<ReactionRecord> reactions) {
            this.messageId = messageId;
            this.channelId = channelId;
            this.serverId = serverId;
            this.reactions = reactions;
        }
    }

    public static class MessageRecord {
        public final long id;
        public final long channelId;
        public final long userId;
        public final String username;
        public final String avatarUrl;
        public final String content;
        public final long createdAt;
        public final String originalContent;
        public final Long editedAt;
        public final Long replyToId;
        public final boolean replyMention;
        public final String replyToUsername;
        public final String replyToContent;
        public final boolean replyToDeleted;
        public final boolean isPinned;
        public final String pinnedBy;
        public final Long pinnedAt;
        public final List<ReactionRecord> reactions;

        public MessageRecord(long id, long channelId, long userId, String username, String content, long createdAt) {
            this(id, channelId, userId, username, null, content, createdAt,
                 null, null, null, false, null, null, false, false, null, null, List.of());
        }

        public MessageRecord(long id, long channelId, long userId, String username, String avatarUrl,
                             String content, long createdAt, String originalContent, Long editedAt,
                             Long replyToId, boolean replyMention, String replyToUsername, String replyToContent,
                             boolean replyToDeleted, boolean isPinned, String pinnedBy, Long pinnedAt,
                             List<ReactionRecord> reactions) {
            this.id = id;
            this.channelId = channelId;
            this.userId = userId;
            this.username = username;
            this.avatarUrl = avatarUrl;
            this.content = content;
            this.createdAt = createdAt;
            this.originalContent = originalContent;
            this.editedAt = editedAt;
            this.replyToId = replyToId;
            this.replyMention = replyMention;
            this.replyToUsername = replyToUsername;
            this.replyToContent = replyToContent;
            this.replyToDeleted = replyToDeleted;
            this.isPinned = isPinned;
            this.pinnedBy = pinnedBy;
            this.pinnedAt = pinnedAt;
            this.reactions = reactions != null ? reactions : List.of();
        }
    }

    public static class ServerMemberRecord {
        public final long userId;
        public final String username;
        public final String role;
        public final boolean isGlobalAdmin;
        public final String avatarUrl;
        public final String bio;

        public ServerMemberRecord(long userId, String username, String role, boolean isGlobalAdmin) {
            this(userId, username, role, isGlobalAdmin, null, "");
        }

        public ServerMemberRecord(long userId, String username, String role, boolean isGlobalAdmin, String avatarUrl, String bio) {
            this.userId = userId;
            this.username = username;
            this.role = role;
            this.isGlobalAdmin = isGlobalAdmin;
            this.avatarUrl = avatarUrl;
            this.bio = bio != null ? bio : "";
        }
    }

    public static class JoinServerResult {
        public final ServerRecord server;
        public final boolean newlyJoined;

        public JoinServerResult(ServerRecord server, boolean newlyJoined) {
            this.server = server;
            this.newlyJoined = newlyJoined;
        }
    }

    public static class SessionRecord {
        public final String token;
        public final long userId;
        public final String username;
        public final boolean isGlobalAdmin;
        public final long createdAt;

        public SessionRecord(String token, long userId, String username, boolean isGlobalAdmin, long createdAt) {
            this.token = token;
            this.userId = userId;
            this.username = username;
            this.isGlobalAdmin = isGlobalAdmin;
            this.createdAt = createdAt;
        }
    }

    public DatabaseManager() throws SQLException {
        this(resolveDefaultDbPath());
    }

    public DatabaseManager(String dbPath) throws SQLException {
        this.dbPath = dbPath;
        File file = new File(dbPath);
        File parent = file.getParentFile();
        if (parent != null && !parent.exists()) {
            parent.mkdirs();
        }
        synchronized (dbLock) {
            openConnection();
            initSchemaAndSeed();
        }
    }

    private static String resolveDefaultDbPath() {
        String envPath = System.getenv("DB_PATH");
        return (envPath != null && !envPath.isBlank()) ? envPath.trim() : "./data/epigaea.db";
    }

    private void openConnection() throws SQLException {
        if (conn != null && !conn.isClosed()) {
            return;
        }
        conn = DriverManager.getConnection("jdbc:sqlite:" + dbPath);
        try (Statement st = conn.createStatement()) {
            st.execute("PRAGMA journal_mode=WAL;");
            st.execute("PRAGMA busy_timeout=5000;");
            st.execute("PRAGMA foreign_keys=ON;");
        }
    }

    private Connection getConnection() throws SQLException {
        if (conn == null || conn.isClosed()) {
            openConnection();
        }
        return conn;
    }

    private void initSchemaAndSeed() throws SQLException {
        Connection c = getConnection();
        try (Statement st = c.createStatement()) {
            st.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    username TEXT UNIQUE NOT NULL COLLATE NOCASE,
                    password_hash TEXT NOT NULL,
                    password_salt TEXT NOT NULL,
                    is_global_admin INTEGER NOT NULL DEFAULT 0,
                    created_at INTEGER NOT NULL
                );
            """);

            st.execute("""
                CREATE TABLE IF NOT EXISTS servers (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT NOT NULL,
                    owner_id INTEGER REFERENCES users(id) ON DELETE SET NULL,
                    invite_code TEXT UNIQUE NOT NULL,
                    is_default INTEGER NOT NULL DEFAULT 0,
                    created_at INTEGER NOT NULL
                );
            """);

            st.execute("""
                CREATE TABLE IF NOT EXISTS server_members (
                    server_id INTEGER NOT NULL REFERENCES servers(id) ON DELETE CASCADE,
                    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                    role TEXT NOT NULL DEFAULT 'MEMBER',
                    joined_at INTEGER NOT NULL,
                    PRIMARY KEY (server_id, user_id)
                );
            """);

            st.execute("""
                CREATE TABLE IF NOT EXISTS channels (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    server_id INTEGER NOT NULL REFERENCES servers(id) ON DELETE CASCADE,
                    name TEXT NOT NULL COLLATE NOCASE,
                    type TEXT NOT NULL CHECK(type IN ('TEXT', 'VOICE')),
                    created_at INTEGER NOT NULL,
                    UNIQUE(server_id, name, type)
                );
            """);

            st.execute("""
                CREATE TABLE IF NOT EXISTS messages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    channel_id INTEGER NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
                    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                    username TEXT NOT NULL,
                    content TEXT NOT NULL,
                    created_at INTEGER NOT NULL
                );
            """);

            st.execute("CREATE INDEX IF NOT EXISTS idx_messages_channel_id ON messages(channel_id, id DESC);");

            st.execute("""
                CREATE TABLE IF NOT EXISTS sessions (
                    token TEXT PRIMARY KEY,
                    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                    username TEXT NOT NULL,
                    is_global_admin INTEGER NOT NULL DEFAULT 0,
                    created_at INTEGER NOT NULL
                );
            """);

            st.execute("""
                CREATE TABLE IF NOT EXISTS channel_reads (
                    channel_id INTEGER NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
                    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                    last_read_message_id INTEGER NOT NULL,
                    read_at INTEGER NOT NULL,
                    PRIMARY KEY (channel_id, user_id)
                );
            """);

            st.execute("""
                CREATE TABLE IF NOT EXISTS message_reactions (
                    message_id INTEGER NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
                    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                    username TEXT NOT NULL,
                    emoji TEXT NOT NULL,
                    created_at INTEGER NOT NULL,
                    PRIMARY KEY (message_id, user_id, emoji)
                );
            """);
        }

        // Safe column migrations for existing databases
        ensureColumn(c, "users", "avatar_url", "TEXT");
        ensureColumn(c, "users", "bio", "TEXT NOT NULL DEFAULT ''");
        ensureColumn(c, "messages", "original_content", "TEXT");
        ensureColumn(c, "messages", "edited_at", "INTEGER");
        ensureColumn(c, "messages", "reply_to_id", "INTEGER REFERENCES messages(id) ON DELETE SET NULL");
        ensureColumn(c, "messages", "reply_mention", "INTEGER NOT NULL DEFAULT 0");
        ensureColumn(c, "messages", "reply_to_deleted", "INTEGER NOT NULL DEFAULT 0");
        ensureColumn(c, "messages", "is_pinned", "INTEGER NOT NULL DEFAULT 0");
        ensureColumn(c, "messages", "pinned_by", "TEXT");
        ensureColumn(c, "messages", "pinned_at", "INTEGER");

        // Seed default "Epigaea Home" server if none exists
        long defaultServerId = -1;
        try (PreparedStatement ps = c.prepareStatement("SELECT id FROM servers WHERE is_default = 1 LIMIT 1");
             ResultSet rs = ps.executeQuery()) {
            if (rs.next()) {
                defaultServerId = rs.getLong("id");
            }
        }

        if (defaultServerId == -1) {
            long now = System.currentTimeMillis();
            c.setAutoCommit(false);
            try {
                String inviteCode = generateUniqueInviteCode(c);
                try (PreparedStatement ps = c.prepareStatement(
                        "INSERT INTO servers (name, owner_id, invite_code, is_default, created_at) VALUES (?, NULL, ?, 1, ?)",
                        Statement.RETURN_GENERATED_KEYS)) {
                    ps.setString(1, "Epigaea Home");
                    ps.setString(2, inviteCode);
                    ps.setLong(3, now);
                    ps.executeUpdate();
                    try (ResultSet keys = ps.getGeneratedKeys()) {
                        if (keys.next()) {
                            defaultServerId = keys.getLong(1);
                        }
                    }
                }
                insertChannelInternal(c, defaultServerId, "general", "TEXT", now);
                insertChannelInternal(c, defaultServerId, "General", "VOICE", now);
                c.commit();
            } catch (SQLException e) {
                c.rollback();
                throw e;
            } finally {
                c.setAutoCommit(true);
            }
        }
    }

    private void ensureColumn(Connection c, String table, String column, String definition) throws SQLException {
        Set<String> existing = new HashSet<>();
        try (Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("PRAGMA table_info(" + table + ")")) {
            while (rs.next()) {
                existing.add(rs.getString("name").toLowerCase());
            }
        }
        if (!existing.contains(column.toLowerCase())) {
            try (Statement st = c.createStatement()) {
                st.execute("ALTER TABLE " + table + " ADD COLUMN " + column + " " + definition);
            }
        }
    }

    private String generateRandomCode() {
        StringBuilder sb = new StringBuilder(INVITE_LENGTH);
        for (int i = 0; i < INVITE_LENGTH; i++) {
            sb.append(INVITE_CHARS.charAt(RANDOM.nextInt(INVITE_CHARS.length())));
        }
        return sb.toString();
    }

    private String generateUniqueInviteCode(Connection c) throws SQLException {
        for (int attempt = 0; attempt < 20; attempt++) {
            String code = generateRandomCode();
            try (PreparedStatement ps = c.prepareStatement("SELECT 1 FROM servers WHERE invite_code = ?")) {
                ps.setString(1, code);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        return code;
                    }
                }
            }
        }
        throw new SQLException("Failed to generate unique invite code");
    }

    private ChannelRecord insertChannelInternal(Connection c, long serverId, String name, String type, long now) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                "INSERT INTO channels (server_id, name, type, created_at) VALUES (?, ?, ?, ?)",
                Statement.RETURN_GENERATED_KEYS)) {
            ps.setLong(1, serverId);
            ps.setString(2, name);
            ps.setString(3, type);
            ps.setLong(4, now);
            ps.executeUpdate();
            try (ResultSet keys = ps.getGeneratedKeys()) {
                long id = keys.next() ? keys.getLong(1) : -1;
                return new ChannelRecord(id, serverId, name, type, now);
            }
        }
    }

    public UserRecord createUser(String username, String passwordHash, String passwordSalt, boolean isGlobalAdmin)
            throws SQLException, DuplicateUsernameException {
        synchronized (dbLock) {
            Connection c = getConnection();
            long now = System.currentTimeMillis();
            c.setAutoCommit(false);
            try {
                long userId;
                try (PreparedStatement ps = c.prepareStatement(
                        "INSERT INTO users (username, password_hash, password_salt, is_global_admin, created_at) VALUES (?, ?, ?, ?, ?)",
                        Statement.RETURN_GENERATED_KEYS)) {
                    ps.setString(1, username);
                    ps.setString(2, passwordHash);
                    ps.setString(3, passwordSalt);
                    ps.setInt(4, isGlobalAdmin ? 1 : 0);
                    ps.setLong(5, now);
                    ps.executeUpdate();
                    try (ResultSet keys = ps.getGeneratedKeys()) {
                        if (!keys.next()) {
                            throw new SQLException("Failed to retrieve user id");
                        }
                        userId = keys.getLong(1);
                    }
                } catch (SQLException e) {
                    if (e.getMessage() != null && e.getMessage().toLowerCase().contains("unique")) {
                        throw new DuplicateUsernameException("Username already exists");
                    }
                    throw e;
                }

                // Auto-join default server
                try (PreparedStatement ps = c.prepareStatement(
                        "INSERT OR IGNORE INTO server_members (server_id, user_id, role, joined_at) " +
                        "SELECT id, ?, 'MEMBER', ? FROM servers WHERE is_default = 1")) {
                    ps.setLong(1, userId);
                    ps.setLong(2, now);
                    ps.executeUpdate();
                }

                c.commit();
                return new UserRecord(userId, username, passwordHash, passwordSalt, isGlobalAdmin, now);
            } catch (SQLException | DuplicateUsernameException e) {
                c.rollback();
                throw e;
            } finally {
                c.setAutoCommit(true);
            }
        }
    }

    public UserRecord findUserByUsername(String username) throws SQLException {
        synchronized (dbLock) {
            Connection c = getConnection();
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT id, username, password_hash, password_salt, is_global_admin, created_at, avatar_url, bio FROM users WHERE username = ?")) {
                ps.setString(1, username);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) return null;
                    return new UserRecord(
                            rs.getLong("id"),
                            rs.getString("username"),
                            rs.getString("password_hash"),
                            rs.getString("password_salt"),
                            rs.getInt("is_global_admin") == 1,
                            rs.getLong("created_at"),
                            rs.getString("avatar_url"),
                            rs.getString("bio")
                    );
                }
            }
        }
    }

    public UserRecord findUserById(long userId) throws SQLException {
        synchronized (dbLock) {
            Connection c = getConnection();
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT id, username, password_hash, password_salt, is_global_admin, created_at, avatar_url, bio FROM users WHERE id = ?")) {
                ps.setLong(1, userId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) return null;
                    return new UserRecord(
                            rs.getLong("id"),
                            rs.getString("username"),
                            rs.getString("password_hash"),
                            rs.getString("password_salt"),
                            rs.getInt("is_global_admin") == 1,
                            rs.getLong("created_at"),
                            rs.getString("avatar_url"),
                            rs.getString("bio")
                    );
                }
            }
        }
    }

    public UserRecord updateUserProfile(long userId, String avatarUrl, String bio) throws SQLException {
        String cleanBio = bio == null ? "" : bio.trim();
        if (cleanBio.length() > 300) {
            throw new IllegalArgumentException("Bio cannot exceed 300 characters");
        }
        String cleanAvatar = (avatarUrl == null || avatarUrl.trim().isEmpty()) ? null : avatarUrl.trim();
        if (cleanAvatar != null) {
            if (cleanAvatar.length() > MAX_MESSAGE_LENGTH) {
                throw new IllegalArgumentException("Avatar exceeds maximum allowed size");
            }
            boolean validUpload = cleanAvatar.startsWith("/api/uploads/") || cleanAvatar.matches("^https?://[^\\s]+/api/uploads/[a-zA-Z0-9_-]+\\.(png|jpg|jpeg|gif|webp|avif)$");
            boolean validData = cleanAvatar.startsWith("data:image/");
            if (!validUpload && !validData) {
                throw new IllegalArgumentException("Invalid avatar format");
            }
        }
        synchronized (dbLock) {
            Connection c = getConnection();
            try (PreparedStatement ps = c.prepareStatement("UPDATE users SET avatar_url = ?, bio = ? WHERE id = ?")) {
                if (cleanAvatar == null) {
                    ps.setNull(1, Types.VARCHAR);
                } else {
                    ps.setString(1, cleanAvatar);
                }
                ps.setString(2, cleanBio);
                ps.setLong(3, userId);
                int updated = ps.executeUpdate();
                if (updated == 0) {
                    throw new IllegalArgumentException("User not found");
                }
            }
            return findUserById(userId);
        }
    }

    public void saveSession(String token, long userId, String username, boolean isGlobalAdmin, long createdAt)
            throws SQLException {
        synchronized (dbLock) {
            Connection c = getConnection();
            try (PreparedStatement ps = c.prepareStatement(
                    "INSERT OR REPLACE INTO sessions (token, user_id, username, is_global_admin, created_at) VALUES (?, ?, ?, ?, ?)")) {
                ps.setString(1, token);
                ps.setLong(2, userId);
                ps.setString(3, username);
                ps.setInt(4, isGlobalAdmin ? 1 : 0);
                ps.setLong(5, createdAt);
                ps.executeUpdate();
            }
        }
    }

    public SessionRecord findSession(String token) throws SQLException {
        synchronized (dbLock) {
            Connection c = getConnection();
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT token, user_id, username, is_global_admin, created_at FROM sessions WHERE token = ?")) {
                ps.setString(1, token);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) return null;
                    return new SessionRecord(
                            rs.getString("token"),
                            rs.getLong("user_id"),
                            rs.getString("username"),
                            rs.getInt("is_global_admin") == 1,
                            rs.getLong("created_at")
                    );
                }
            }
        }
    }

    public List<ServerRecord> getUserServers(long userId) throws SQLException {
        synchronized (dbLock) {
            Connection c = getConnection();
            List<ServerRecord> list = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT s.id, s.name, s.owner_id, s.invite_code, s.is_default, s.created_at, sm.role " +
                    "FROM servers s JOIN server_members sm ON s.id = sm.server_id " +
                    "WHERE sm.user_id = ? ORDER BY s.is_default DESC, s.id ASC")) {
                ps.setLong(1, userId);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        long rawOwner = rs.getLong("owner_id");
                        Long ownerId = rs.wasNull() ? null : rawOwner;
                        list.add(new ServerRecord(
                                rs.getLong("id"),
                                rs.getString("name"),
                                ownerId,
                                rs.getString("invite_code"),
                                rs.getInt("is_default") == 1,
                                rs.getLong("created_at"),
                                rs.getString("role")
                        ));
                    }
                }
            }
            return list;
        }
    }

    public ServerRecord getServerForUser(long serverId, long userId) throws SQLException {
        synchronized (dbLock) {
            Connection c = getConnection();
            return getServerForUserInternal(c, serverId, userId);
        }
    }

    private ServerRecord getServerForUserInternal(Connection c, long serverId, long userId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                "SELECT s.id, s.name, s.owner_id, s.invite_code, s.is_default, s.created_at, sm.role " +
                "FROM servers s JOIN server_members sm ON s.id = sm.server_id " +
                "WHERE s.id = ? AND sm.user_id = ?")) {
            ps.setLong(1, serverId);
            ps.setLong(2, userId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return null;
                long rawOwner = rs.getLong("owner_id");
                Long ownerId = rs.wasNull() ? null : rawOwner;
                return new ServerRecord(
                        rs.getLong("id"),
                        rs.getString("name"),
                        ownerId,
                        rs.getString("invite_code"),
                        rs.getInt("is_default") == 1,
                        rs.getLong("created_at"),
                        rs.getString("role")
                );
            }
        }
    }

    public boolean isServerMember(long serverId, long userId) throws SQLException {
        synchronized (dbLock) {
            Connection c = getConnection();
            return isServerMemberInternal(c, serverId, userId);
        }
    }

    private boolean isServerMemberInternal(Connection c, long serverId, long userId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                "SELECT 1 FROM server_members WHERE server_id = ? AND user_id = ?")) {
            ps.setLong(1, serverId);
            ps.setLong(2, userId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        }
    }

    public boolean canManageServer(long serverId, long userId) throws SQLException {
        synchronized (dbLock) {
            Connection c = getConnection();
            return canManageServerInternal(c, serverId, userId);
        }
    }

    private boolean canManageServerInternal(Connection c, long serverId, long userId) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT is_global_admin FROM users WHERE id = ?")) {
            ps.setLong(1, userId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next() && rs.getInt("is_global_admin") == 1) {
                    return true;
                }
            }
        }
        try (PreparedStatement ps = c.prepareStatement(
                "SELECT s.owner_id, sm.role FROM servers s " +
                "LEFT JOIN server_members sm ON s.id = sm.server_id AND sm.user_id = ? " +
                "WHERE s.id = ?")) {
            ps.setLong(1, userId);
            ps.setLong(2, serverId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return false;
                long ownerId = rs.getLong("owner_id");
                if (!rs.wasNull() && ownerId == userId) return true;
                String role = rs.getString("role");
                return "OWNER".equalsIgnoreCase(role) || "ADMIN".equalsIgnoreCase(role);
            }
        }
    }

    public ServerRecord createServer(long ownerId, String name) throws SQLException {
        if (name == null || name.trim().isEmpty() || name.trim().length() > 50) {
            throw new IllegalArgumentException("Server name must be 1 to 50 characters");
        }
        String cleanName = name.trim();
        synchronized (dbLock) {
            Connection c = getConnection();
            long now = System.currentTimeMillis();
            c.setAutoCommit(false);
            try {
                String inviteCode = generateUniqueInviteCode(c);
                long serverId;
                try (PreparedStatement ps = c.prepareStatement(
                        "INSERT INTO servers (name, owner_id, invite_code, is_default, created_at) VALUES (?, ?, ?, 0, ?)",
                        Statement.RETURN_GENERATED_KEYS)) {
                    ps.setString(1, cleanName);
                    ps.setLong(2, ownerId);
                    ps.setString(3, inviteCode);
                    ps.setLong(4, now);
                    ps.executeUpdate();
                    try (ResultSet keys = ps.getGeneratedKeys()) {
                        if (!keys.next()) throw new SQLException("Failed to create server");
                        serverId = keys.getLong(1);
                    }
                }

                try (PreparedStatement ps = c.prepareStatement(
                        "INSERT INTO server_members (server_id, user_id, role, joined_at) VALUES (?, ?, 'OWNER', ?)")) {
                    ps.setLong(1, serverId);
                    ps.setLong(2, ownerId);
                    ps.setLong(3, now);
                    ps.executeUpdate();
                }

                insertChannelInternal(c, serverId, "general", "TEXT", now);
                insertChannelInternal(c, serverId, "General", "VOICE", now);

                c.commit();
                return new ServerRecord(serverId, cleanName, ownerId, inviteCode, false, now, "OWNER");
            } catch (SQLException e) {
                c.rollback();
                throw e;
            } finally {
                c.setAutoCommit(true);
            }
        }
    }

    public JoinServerResult joinServerByCode(long userId, String inviteCode) throws SQLException {
        if (inviteCode == null || inviteCode.trim().isEmpty()) {
            throw new IllegalArgumentException("Invite code is required");
        }
        String normalized = inviteCode.trim().toUpperCase();
        synchronized (dbLock) {
            Connection c = getConnection();
            long serverId;
            String name;
            Long ownerId;
            boolean isDefault;
            long createdAt;

            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT id, name, owner_id, invite_code, is_default, created_at FROM servers WHERE invite_code = ?")) {
                ps.setString(1, normalized);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) {
                        throw new IllegalArgumentException("Invalid invite room code");
                    }
                    serverId = rs.getLong("id");
                    name = rs.getString("name");
                    long rawOwner = rs.getLong("owner_id");
                    ownerId = rs.wasNull() ? null : rawOwner;
                    isDefault = rs.getInt("is_default") == 1;
                    createdAt = rs.getLong("created_at");
                }
            }

            ServerRecord existing = getServerForUserInternal(c, serverId, userId);
            if (existing != null) {
                return new JoinServerResult(existing, false);
            }

            long now = System.currentTimeMillis();
            try (PreparedStatement ps = c.prepareStatement(
                    "INSERT INTO server_members (server_id, user_id, role, joined_at) VALUES (?, ?, 'MEMBER', ?)")) {
                ps.setLong(1, serverId);
                ps.setLong(2, userId);
                ps.setLong(3, now);
                ps.executeUpdate();
            }

            return new JoinServerResult(
                    new ServerRecord(serverId, name, ownerId, normalized, isDefault, createdAt, "MEMBER"),
                    true
            );
        }
    }

    public String regenerateInviteCode(long serverId, long actorUserId) throws SQLException {
        synchronized (dbLock) {
            Connection c = getConnection();
            if (!canManageServerInternal(c, serverId, actorUserId)) {
                throw new SecurityException("Only the server owner or a global admin can regenerate invite codes");
            }
            String newCode = generateUniqueInviteCode(c);
            try (PreparedStatement ps = c.prepareStatement("UPDATE servers SET invite_code = ? WHERE id = ?")) {
                ps.setString(1, newCode);
                ps.setLong(2, serverId);
                int updated = ps.executeUpdate();
                if (updated == 0) {
                    throw new IllegalArgumentException("Server not found");
                }
            }
            return newCode;
        }
    }

    public List<ChannelRecord> getServerChannels(long serverId) throws SQLException {
        synchronized (dbLock) {
            Connection c = getConnection();
            List<ChannelRecord> list = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT id, server_id, name, type, created_at FROM channels WHERE server_id = ? ORDER BY type ASC, id ASC")) {
                ps.setLong(1, serverId);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        list.add(new ChannelRecord(
                                rs.getLong("id"),
                                rs.getLong("server_id"),
                                rs.getString("name"),
                                rs.getString("type"),
                                rs.getLong("created_at")
                        ));
                    }
                }
            }
            return list;
        }
    }

    public ChannelRecord getChannelById(long channelId) throws SQLException {
        synchronized (dbLock) {
            Connection c = getConnection();
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT id, server_id, name, type, created_at FROM channels WHERE id = ?")) {
                ps.setLong(1, channelId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (!rs.next()) return null;
                    return new ChannelRecord(
                            rs.getLong("id"),
                            rs.getLong("server_id"),
                            rs.getString("name"),
                            rs.getString("type"),
                            rs.getLong("created_at")
                    );
                }
            }
        }
    }

    public List<ServerMemberRecord> getServerMembers(long serverId) throws SQLException {
        synchronized (dbLock) {
            Connection c = getConnection();
            List<ServerMemberRecord> list = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT u.id, u.username, sm.role, u.is_global_admin, u.avatar_url, u.bio " +
                    "FROM server_members sm JOIN users u ON sm.user_id = u.id " +
                    "WHERE sm.server_id = ? ORDER BY u.username ASC")) {
                ps.setLong(1, serverId);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        list.add(new ServerMemberRecord(
                                rs.getLong("id"),
                                rs.getString("username"),
                                rs.getString("role"),
                                rs.getInt("is_global_admin") == 1,
                                rs.getString("avatar_url"),
                                rs.getString("bio")
                        ));
                    }
                }
            }
            return list;
        }
    }

    public ChannelRecord createChannel(long serverId, long actorUserId, String name, String type)
            throws SQLException, DuplicateChannelException {
        if (name == null || name.trim().isEmpty() || name.trim().length() > 32) {
            throw new IllegalArgumentException("Channel name must be 1 to 32 characters");
        }
        String cleanName = name.trim();
        String normalizedType = type == null ? "" : type.trim().toUpperCase();
        if (!"TEXT".equals(normalizedType) && !"VOICE".equals(normalizedType)) {
            throw new IllegalArgumentException("Channel type must be TEXT or VOICE");
        }

        synchronized (dbLock) {
            Connection c = getConnection();
            if (!canManageServerInternal(c, serverId, actorUserId)) {
                throw new SecurityException("Only the server owner or a global admin can add channels");
            }
            try {
                return insertChannelInternal(c, serverId, cleanName, normalizedType, System.currentTimeMillis());
            } catch (SQLException e) {
                if (e.getMessage() != null && e.getMessage().toLowerCase().contains("unique")) {
                    throw new DuplicateChannelException("A " + normalizedType.toLowerCase() + " channel with that name already exists");
                }
                throw e;
            }
        }
    }

    public ChannelRecord deleteChannel(long serverId, long channelId, long actorUserId) throws SQLException {
        synchronized (dbLock) {
            Connection c = getConnection();
            if (!canManageServerInternal(c, serverId, actorUserId)) {
                throw new SecurityException("Only the server owner or a global admin can delete channels");
            }

            ChannelRecord target = null;
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT id, server_id, name, type, created_at FROM channels WHERE id = ? AND server_id = ?")) {
                ps.setLong(1, channelId);
                ps.setLong(2, serverId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        target = new ChannelRecord(
                                rs.getLong("id"),
                                rs.getLong("server_id"),
                                rs.getString("name"),
                                rs.getString("type"),
                                rs.getLong("created_at")
                        );
                    }
                }
            }
            if (target == null) {
                throw new IllegalArgumentException("Channel not found in this server");
            }

            if ("TEXT".equals(target.type)) {
                try (PreparedStatement ps = c.prepareStatement(
                        "SELECT COUNT(*) FROM channels WHERE server_id = ? AND type = 'TEXT'")) {
                    ps.setLong(1, serverId);
                    try (ResultSet rs = ps.executeQuery()) {
                        if (rs.next() && rs.getInt(1) <= 1) {
                            throw new IllegalStateException("Cannot delete the last text channel in a server");
                        }
                    }
                }
            }

            try (PreparedStatement ps = c.prepareStatement("DELETE FROM channels WHERE id = ? AND server_id = ?")) {
                ps.setLong(1, channelId);
                ps.setLong(2, serverId);
                ps.executeUpdate();
            }
            return target;
        }
    }

    public MessageRecord saveMessage(long channelId, long userId, String username, String content) throws SQLException {
        return saveMessage(channelId, userId, username, content, null, false);
    }

    public MessageRecord saveMessage(long channelId, long userId, String username, String content,
                                     Long replyToId, boolean replyMention) throws SQLException {
        if (content == null || content.trim().isEmpty()) {
            throw new IllegalArgumentException("Message cannot be empty");
        }
        if (content.length() > MAX_MESSAGE_LENGTH) {
            throw new IllegalArgumentException("Message exceeds maximum allowed length");
        }
        synchronized (dbLock) {
            Connection c = getConnection();
            long serverId = -1;
            String type = null;
            try (PreparedStatement ps = c.prepareStatement("SELECT server_id, type FROM channels WHERE id = ?")) {
                ps.setLong(1, channelId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        serverId = rs.getLong("server_id");
                        type = rs.getString("type");
                    }
                }
            }
            if (serverId == -1 || !"TEXT".equals(type)) {
                throw new IllegalArgumentException("Text channel does not exist");
            }
            if (!isServerMemberInternal(c, serverId, userId)) {
                throw new SecurityException("You are not a member of this server");
            }

            Long verifiedReplyId = null;
            if (replyToId != null && replyToId > 0) {
                try (PreparedStatement ps = c.prepareStatement("SELECT id FROM messages WHERE id = ? AND channel_id = ?")) {
                    ps.setLong(1, replyToId);
                    ps.setLong(2, channelId);
                    try (ResultSet rs = ps.executeQuery()) {
                        if (rs.next()) {
                            verifiedReplyId = replyToId;
                        }
                    }
                }
            }

            long now = System.currentTimeMillis();
            long msgId = -1;
            try (PreparedStatement ps = c.prepareStatement(
                    "INSERT INTO messages (channel_id, user_id, username, content, created_at, reply_to_id, reply_mention) " +
                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    Statement.RETURN_GENERATED_KEYS)) {
                ps.setLong(1, channelId);
                ps.setLong(2, userId);
                ps.setString(3, username);
                ps.setString(4, content);
                ps.setLong(5, now);
                if (verifiedReplyId == null) {
                    ps.setNull(6, Types.INTEGER);
                } else {
                    ps.setLong(6, verifiedReplyId);
                }
                ps.setInt(7, (verifiedReplyId != null && replyMention) ? 1 : 0);
                ps.executeUpdate();
                try (ResultSet keys = ps.getGeneratedKeys()) {
                    if (keys.next()) {
                        msgId = keys.getLong(1);
                    }
                }
            }
            return getMessageByIdInternal(c, msgId);
        }
    }

    public MessageRecord editMessage(long messageId, long actorUserId, String newContent) throws SQLException {
        if (newContent == null || newContent.trim().isEmpty()) {
            throw new IllegalArgumentException("Message cannot be empty");
        }
        if (newContent.length() > MAX_MESSAGE_LENGTH) {
            throw new IllegalArgumentException("Message exceeds maximum allowed length");
        }
        synchronized (dbLock) {
            Connection c = getConnection();
            long ownerUserId = -1;
            long channelId = -1;
            try (PreparedStatement ps = c.prepareStatement("SELECT user_id, channel_id FROM messages WHERE id = ?")) {
                ps.setLong(1, messageId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        ownerUserId = rs.getLong("user_id");
                        channelId = rs.getLong("channel_id");
                    }
                }
            }
            if (channelId == -1) {
                throw new IllegalArgumentException("Message not found");
            }
            if (ownerUserId != actorUserId) {
                throw new SecurityException("You can only edit your own messages");
            }

            long now = System.currentTimeMillis();
            try (PreparedStatement ps = c.prepareStatement(
                    "UPDATE messages SET original_content = COALESCE(original_content, content), content = ?, edited_at = ? WHERE id = ?")) {
                ps.setString(1, newContent);
                ps.setLong(2, now);
                ps.setLong(3, messageId);
                ps.executeUpdate();
            }
            return getMessageByIdInternal(c, messageId);
        }
    }

    public DeletedMessageInfo deleteMessage(long messageId, long actorUserId) throws SQLException {
        synchronized (dbLock) {
            Connection c = getConnection();
            long ownerUserId = -1;
            long channelId = -1;
            long serverId = -1;
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT m.user_id, m.channel_id, c.server_id FROM messages m " +
                    "JOIN channels c ON m.channel_id = c.id WHERE m.id = ?")) {
                ps.setLong(1, messageId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        ownerUserId = rs.getLong("user_id");
                        channelId = rs.getLong("channel_id");
                        serverId = rs.getLong("server_id");
                    }
                }
            }
            if (channelId == -1) {
                throw new IllegalArgumentException("Message not found");
            }
            if (ownerUserId != actorUserId && !canManageServerInternal(c, serverId, actorUserId)) {
                throw new SecurityException("Only the message author, server owner, or a global admin can delete this message");
            }

            c.setAutoCommit(false);
            try {
                try (PreparedStatement ps = c.prepareStatement(
                        "UPDATE messages SET reply_to_id = NULL, reply_to_deleted = 1 WHERE reply_to_id = ?")) {
                    ps.setLong(1, messageId);
                    ps.executeUpdate();
                }
                try (PreparedStatement ps = c.prepareStatement("DELETE FROM messages WHERE id = ?")) {
                    ps.setLong(1, messageId);
                    ps.executeUpdate();
                }
                c.commit();
            } catch (SQLException e) {
                c.rollback();
                throw e;
            } finally {
                c.setAutoCommit(true);
            }
            return new DeletedMessageInfo(messageId, channelId, serverId);
        }
    }

    public ReadReceiptRecord markChannelRead(long channelId, long userId, long lastReadMessageId) throws SQLException {
        synchronized (dbLock) {
            Connection c = getConnection();
            long serverId = -1;
            try (PreparedStatement ps = c.prepareStatement("SELECT server_id FROM channels WHERE id = ?")) {
                ps.setLong(1, channelId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        serverId = rs.getLong("server_id");
                    }
                }
            }
            if (serverId == -1) {
                throw new IllegalArgumentException("Channel not found");
            }
            if (!isServerMemberInternal(c, serverId, userId)) {
                throw new SecurityException("You are not a member of this server");
            }

            long now = System.currentTimeMillis();
            try (PreparedStatement ps = c.prepareStatement(
                    "INSERT INTO channel_reads (channel_id, user_id, last_read_message_id, read_at) VALUES (?, ?, ?, ?) " +
                    "ON CONFLICT(channel_id, user_id) DO UPDATE SET " +
                    "last_read_message_id = MAX(channel_reads.last_read_message_id, excluded.last_read_message_id), " +
                    "read_at = CASE WHEN excluded.last_read_message_id > channel_reads.last_read_message_id THEN excluded.read_at ELSE channel_reads.read_at END")) {
                ps.setLong(1, channelId);
                ps.setLong(2, userId);
                ps.setLong(3, lastReadMessageId);
                ps.setLong(4, now);
                ps.executeUpdate();
            }

            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT cr.channel_id, cr.user_id, u.username, u.avatar_url, cr.last_read_message_id, cr.read_at " +
                    "FROM channel_reads cr JOIN users u ON cr.user_id = u.id " +
                    "WHERE cr.channel_id = ? AND cr.user_id = ?")) {
                ps.setLong(1, channelId);
                ps.setLong(2, userId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        return new ReadReceiptRecord(
                                rs.getLong("channel_id"),
                                rs.getLong("user_id"),
                                rs.getString("username"),
                                rs.getString("avatar_url"),
                                rs.getLong("last_read_message_id"),
                                rs.getLong("read_at")
                        );
                    }
                }
            }
            return null;
        }
    }

    public List<ReadReceiptRecord> getChannelReadReceipts(long channelId) throws SQLException {
        synchronized (dbLock) {
            Connection c = getConnection();
            List<ReadReceiptRecord> list = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT cr.channel_id, cr.user_id, u.username, u.avatar_url, cr.last_read_message_id, cr.read_at " +
                    "FROM channel_reads cr JOIN users u ON cr.user_id = u.id " +
                    "WHERE cr.channel_id = ? ORDER BY cr.read_at DESC")) {
                ps.setLong(1, channelId);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        list.add(new ReadReceiptRecord(
                                rs.getLong("channel_id"),
                                rs.getLong("user_id"),
                                rs.getString("username"),
                                rs.getString("avatar_url"),
                                rs.getLong("last_read_message_id"),
                                rs.getLong("read_at")
                        ));
                    }
                }
            }
            return list;
        }
    }

    public Map<Long, Integer> getUnreadCountsForServer(long serverId, long userId) throws SQLException {
        synchronized (dbLock) {
            Connection c = getConnection();
            Map<Long, Integer> counts = new HashMap<>();
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT ch.id AS channel_id, " +
                    "(SELECT COUNT(*) FROM messages m WHERE m.channel_id = ch.id " +
                    " AND m.id > COALESCE(cr.last_read_message_id, 0) AND m.user_id != ?) AS unread_count " +
                    "FROM channels ch " +
                    "LEFT JOIN channel_reads cr ON cr.channel_id = ch.id AND cr.user_id = ? " +
                    "WHERE ch.server_id = ? AND ch.type = 'TEXT'")) {
                ps.setLong(1, userId);
                ps.setLong(2, userId);
                ps.setLong(3, serverId);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        counts.put(rs.getLong("channel_id"), rs.getInt("unread_count"));
                    }
                }
            }
            return counts;
        }
    }

    public ReactionUpdateResult toggleReaction(long messageId, long userId, String username, String emoji) throws SQLException {
        if (emoji == null || emoji.trim().isEmpty() || emoji.trim().length() > 16) {
            throw new IllegalArgumentException("Invalid emoji");
        }
        String cleanEmoji = emoji.trim();
        synchronized (dbLock) {
            Connection c = getConnection();
            long channelId = -1;
            long serverId = -1;
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT m.channel_id, c.server_id FROM messages m JOIN channels c ON m.channel_id = c.id WHERE m.id = ?")) {
                ps.setLong(1, messageId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        channelId = rs.getLong("channel_id");
                        serverId = rs.getLong("server_id");
                    }
                }
            }
            if (channelId == -1) {
                throw new IllegalArgumentException("Message not found");
            }
            if (!isServerMemberInternal(c, serverId, userId)) {
                throw new SecurityException("You are not a member of this server");
            }

            boolean exists = false;
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT 1 FROM message_reactions WHERE message_id = ? AND user_id = ? AND emoji = ?")) {
                ps.setLong(1, messageId);
                ps.setLong(2, userId);
                ps.setString(3, cleanEmoji);
                try (ResultSet rs = ps.executeQuery()) {
                    exists = rs.next();
                }
            }

            if (exists) {
                try (PreparedStatement ps = c.prepareStatement(
                        "DELETE FROM message_reactions WHERE message_id = ? AND user_id = ? AND emoji = ?")) {
                    ps.setLong(1, messageId);
                    ps.setLong(2, userId);
                    ps.setString(3, cleanEmoji);
                    ps.executeUpdate();
                }
            } else {
                try (PreparedStatement ps = c.prepareStatement(
                        "INSERT INTO message_reactions (message_id, user_id, username, emoji, created_at) VALUES (?, ?, ?, ?, ?)")) {
                    ps.setLong(1, messageId);
                    ps.setLong(2, userId);
                    ps.setString(3, username);
                    ps.setString(4, cleanEmoji);
                    ps.setLong(5, System.currentTimeMillis());
                    ps.executeUpdate();
                }
            }

            List<ReactionRecord> reactions = loadReactionsForMessages(c, List.of(messageId))
                    .getOrDefault(messageId, List.of());
            return new ReactionUpdateResult(messageId, channelId, serverId, reactions);
        }
    }

    public MessageRecord setMessagePinned(long messageId, long actorUserId, String actorUsername, boolean pinned) throws SQLException {
        synchronized (dbLock) {
            Connection c = getConnection();
            long serverId = -1;
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT c.server_id FROM messages m JOIN channels c ON m.channel_id = c.id WHERE m.id = ?")) {
                ps.setLong(1, messageId);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        serverId = rs.getLong("server_id");
                    }
                }
            }
            if (serverId == -1) {
                throw new IllegalArgumentException("Message not found");
            }
            if (!canManageServerInternal(c, serverId, actorUserId)) {
                throw new SecurityException("Only the server owner or a global admin can pin or unpin messages");
            }

            try (PreparedStatement ps = c.prepareStatement(
                    "UPDATE messages SET is_pinned = ?, pinned_by = ?, pinned_at = ? WHERE id = ?")) {
                ps.setInt(1, pinned ? 1 : 0);
                if (pinned) {
                    ps.setString(2, actorUsername);
                    ps.setLong(3, System.currentTimeMillis());
                } else {
                    ps.setNull(2, Types.VARCHAR);
                    ps.setNull(3, Types.INTEGER);
                }
                ps.setLong(4, messageId);
                ps.executeUpdate();
            }
            return getMessageByIdInternal(c, messageId);
        }
    }

    public List<MessageRecord> getChannelMessages(long channelId, long userId, int limit) throws SQLException {
        synchronized (dbLock) {
            Connection c = getConnection();
            verifyChannelMembershipInternal(c, channelId, userId);
            List<MessageRecord> list = fetchMessagesInternal(
                    c, "WHERE m.channel_id = ? ORDER BY m.id DESC LIMIT ?", channelId, Math.max(1, Math.min(limit, 500)));
            Collections.reverse(list);
            return list;
        }
    }

    public List<MessageRecord> getPinnedMessages(long channelId, long userId) throws SQLException {
        synchronized (dbLock) {
            Connection c = getConnection();
            verifyChannelMembershipInternal(c, channelId, userId);
            return fetchMessagesInternal(
                    c, "WHERE m.channel_id = ? AND m.is_pinned = 1 ORDER BY m.pinned_at DESC, m.id DESC LIMIT ?", channelId, 50);
        }
    }

    private void verifyChannelMembershipInternal(Connection c, long channelId, long userId) throws SQLException {
        long serverId = -1;
        try (PreparedStatement ps = c.prepareStatement("SELECT server_id FROM channels WHERE id = ?")) {
            ps.setLong(1, channelId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    serverId = rs.getLong("server_id");
                }
            }
        }
        if (serverId == -1) {
            throw new IllegalArgumentException("Channel not found");
        }
        if (!isServerMemberInternal(c, serverId, userId)) {
            throw new SecurityException("You are not a member of this server");
        }
    }

    private MessageRecord getMessageByIdInternal(Connection c, long messageId) throws SQLException {
        List<MessageRecord> rows = fetchMessagesInternal(c, "WHERE m.id = ? LIMIT ?", messageId, 1);
        return rows.isEmpty() ? null : rows.get(0);
    }

    private List<MessageRecord> fetchMessagesInternal(Connection c, String whereAndLimit, long firstParam, int limit) throws SQLException {
        String sql =
                "SELECT m.id, m.channel_id, m.user_id, m.username, u.avatar_url, m.content, m.created_at, " +
                "m.original_content, m.edited_at, m.reply_to_id, m.reply_mention, m.reply_to_deleted, " +
                "p.username AS reply_username, p.content AS reply_content, " +
                "m.is_pinned, m.pinned_by, m.pinned_at " +
                "FROM messages m " +
                "LEFT JOIN users u ON m.user_id = u.id " +
                "LEFT JOIN messages p ON m.reply_to_id = p.id " +
                whereAndLimit;

        List<MessageRecord> raw = new ArrayList<>();
        List<Long> ids = new ArrayList<>();
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setLong(1, firstParam);
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    long id = rs.getLong("id");
                    ids.add(id);
                    long rawEdited = rs.getLong("edited_at");
                    Long editedAt = rs.wasNull() ? null : rawEdited;
                    long rawReplyId = rs.getLong("reply_to_id");
                    Long replyToId = rs.wasNull() ? null : rawReplyId;
                    long rawPinnedAt = rs.getLong("pinned_at");
                    Long pinnedAt = rs.wasNull() ? null : rawPinnedAt;

                    raw.add(new MessageRecord(
                            id,
                            rs.getLong("channel_id"),
                            rs.getLong("user_id"),
                            rs.getString("username"),
                            rs.getString("avatar_url"),
                            rs.getString("content"),
                            rs.getLong("created_at"),
                            rs.getString("original_content"),
                            editedAt,
                            replyToId,
                            rs.getInt("reply_mention") == 1,
                            rs.getString("reply_username"),
                            rs.getString("reply_content"),
                            rs.getInt("reply_to_deleted") == 1,
                            rs.getInt("is_pinned") == 1,
                            rs.getString("pinned_by"),
                            pinnedAt,
                            List.of()
                    ));
                }
            }
        }

        if (ids.isEmpty()) return raw;
        Map<Long, List<ReactionRecord>> reactionsMap = loadReactionsForMessages(c, ids);
        List<MessageRecord> enriched = new ArrayList<>(raw.size());
        for (MessageRecord m : raw) {
            List<ReactionRecord> rx = reactionsMap.getOrDefault(m.id, List.of());
            enriched.add(new MessageRecord(
                    m.id, m.channelId, m.userId, m.username, m.avatarUrl,
                    m.content, m.createdAt, m.originalContent, m.editedAt,
                    m.replyToId, m.replyMention, m.replyToUsername, m.replyToContent,
                    m.replyToDeleted, m.isPinned, m.pinnedBy, m.pinnedAt, rx
            ));
        }
        return enriched;
    }

    private Map<Long, List<ReactionRecord>> loadReactionsForMessages(Connection c, List<Long> messageIds) throws SQLException {
        Map<Long, Map<String, List<String>>> grouped = new HashMap<>();
        if (messageIds.isEmpty()) return Collections.emptyMap();

        StringBuilder placeholders = new StringBuilder();
        for (int i = 0; i < messageIds.size(); i++) {
            if (i > 0) placeholders.append(',');
            placeholders.append('?');
        }
        String sql = "SELECT message_id, emoji, username FROM message_reactions " +
                     "WHERE message_id IN (" + placeholders + ") ORDER BY created_at ASC";
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            for (int i = 0; i < messageIds.size(); i++) {
                ps.setLong(i + 1, messageIds.get(i));
            }
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    long msgId = rs.getLong("message_id");
                    String emoji = rs.getString("emoji");
                    String uname = rs.getString("username");
                    grouped.computeIfAbsent(msgId, k -> new LinkedHashMap<>())
                           .computeIfAbsent(emoji, k -> new ArrayList<>())
                           .add(uname);
                }
            }
        }

        Map<Long, List<ReactionRecord>> result = new HashMap<>();
        for (Map.Entry<Long, Map<String, List<String>>> entry : grouped.entrySet()) {
            List<ReactionRecord> list = new ArrayList<>();
            for (Map.Entry<String, List<String>> e : entry.getValue().entrySet()) {
                list.add(new ReactionRecord(e.getKey(), e.getValue()));
            }
            result.put(entry.getKey(), list);
        }
        return result;
    }

    @Override
    public void close() throws SQLException {
        synchronized (dbLock) {
            if (conn != null && !conn.isClosed()) {
                try (Statement st = conn.createStatement()) {
                    st.execute("PRAGMA wal_checkpoint(TRUNCATE);");
                } catch (SQLException ignored) {
                    // Best-effort checkpoint before closing
                }
                conn.close();
            }
        }
    }
}
