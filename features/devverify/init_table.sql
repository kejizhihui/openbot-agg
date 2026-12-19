-- devverify_requests 表（豆包验证请求队列）
CREATE TABLE IF NOT EXISTS devverify_requests (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    type TEXT,
    params TEXT DEFAULT '',
    status INTEGER DEFAULT 0,
    result TEXT DEFAULT '',
    created_at TEXT,
    updated_at TEXT
);
