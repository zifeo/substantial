-- The statements of the SQLite store, shared by every host, each under its name.
-- ?1 is the namespace, always empty as the database is one, and ?2 the key. Instants are
-- milliseconds since the epoch.

-- § fzg7hw4g5.a@pfjzv
-- name: schema
CREATE TABLE version (version INTEGER NOT NULL);
INSERT INTO version VALUES (1);
CREATE TABLE objects (
  ns TEXT NOT NULL,
  key TEXT NOT NULL,
  etag TEXT NOT NULL,
  expires_at INTEGER,
  PRIMARY KEY (ns, key)
) WITHOUT ROWID;
CREATE INDEX objects_expires_at ON objects (ns, expires_at) WHERE expires_at IS NOT NULL;
-- With row ids: a table without holds at most about a quarter of a page in a row, so each part of
-- 1 KiB would take a page of its own, of 4 KiB.
CREATE TABLE parts (
  ns TEXT NOT NULL,
  key TEXT NOT NULL,
  n INTEGER NOT NULL,
  data BLOB NOT NULL,
  PRIMARY KEY (ns, key, n),
  FOREIGN KEY (ns, key) REFERENCES objects ON DELETE CASCADE
);

-- § end fzg7hw4g5.a

-- name: tables
SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%';

-- name: version
SELECT version FROM version;

-- ?3 the new ETag, ?4 the instant it expires at or null, ?5 now.
-- name: create
INSERT INTO objects (ns, key, etag, expires_at) VALUES (?1, ?2, ?3, ?4)
ON CONFLICT (ns, key) DO UPDATE SET etag = excluded.etag, expires_at = excluded.expires_at
  WHERE expires_at <= ?5;

-- ?3 the new ETag, ?4 the instant it expires at or null, ?5 now, ?6 the ETag named.
-- name: cas
UPDATE objects SET etag = ?3, expires_at = ?4
WHERE ns = ?1 AND key = ?2 AND etag = ?6 AND (expires_at IS NULL OR expires_at > ?5);

-- ?3 the number of the part, ?4 its bytes.
-- name: part
INSERT INTO parts (ns, key, n, data) VALUES (?1, ?2, ?3, ?4)
ON CONFLICT (ns, key, n) DO UPDATE SET data = excluded.data WHERE data <> excluded.data;

-- ?3 how many parts the value has.
-- name: cut
DELETE FROM parts WHERE ns = ?1 AND key = ?2 AND n >= ?3;

-- ?3 now.
-- name: get
SELECT o.etag, p.data FROM objects o JOIN parts p USING (ns, key)
WHERE o.ns = ?1 AND o.key = ?2 AND (o.expires_at IS NULL OR o.expires_at > ?3)
ORDER BY p.n;

-- ?2 the prefix, ?3 the key to start after, ?4 the bound above the prefix, ?5 the most keys, ?6 now.
-- name: list
SELECT key, etag, expires_at IS NOT NULL FROM objects
WHERE ns = ?1 AND key >= ?2 AND key > ?3 AND key < ?4 AND (expires_at IS NULL OR expires_at > ?6)
ORDER BY key LIMIT ?5;

-- name: delete
DELETE FROM objects WHERE ns = ?1 AND key = ?2;

-- One expired key; ?2 now.
-- name: sweep
DELETE FROM objects WHERE (ns, key) IN (
  SELECT ns, key FROM objects WHERE ns = ?1 AND expires_at <= ?2 LIMIT 1
);
