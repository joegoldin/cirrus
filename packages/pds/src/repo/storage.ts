import { type Cid, parseCid } from "@atproto/lex-data";
import { BlockMap, type CommitData } from "@atproto/repo";
import { ReadableBlockstore, type RepoStorage } from "@atproto/repo";

/**
 * SQLite-backed repository storage for Cloudflare Durable Objects.
 *
 * Implements the RepoStorage interface from @atproto/repo, storing blocks
 * in a SQLite database within a Durable Object.
 */
export class SqliteRepoStorage
	extends ReadableBlockstore
	implements RepoStorage
{
	private readonly sql: SqlStorage;
	constructor(private readonly store: DurableObjectStorage) {
		super();
		this.sql = store.sql;
	}

	/**
	 * Initialize the database schema. Should be called once on DO startup.
	 * @param initialActive - Whether the account should start in active state (default true)
	 */
	initSchema(initialActive: boolean = true): void {
		this.sql.exec(`
			-- Block storage (MST nodes + record blocks)
			CREATE TABLE IF NOT EXISTS blocks (
				cid TEXT PRIMARY KEY,
				bytes BLOB NOT NULL,
				rev TEXT NOT NULL
			);

			CREATE INDEX IF NOT EXISTS idx_blocks_rev ON blocks(rev);

			-- Repo state (single row)
			CREATE TABLE IF NOT EXISTS repo_state (
				id INTEGER PRIMARY KEY CHECK (id = 1),
				root_cid TEXT,
				rev TEXT,
				seq INTEGER NOT NULL DEFAULT 0,
				active INTEGER NOT NULL DEFAULT 1,
				email TEXT
			);

			-- Initialize with empty state if not exists
			INSERT OR IGNORE INTO repo_state (id, root_cid, rev, seq, active)
			VALUES (1, NULL, NULL, 0, ${initialActive ? 1 : 0});

			-- Firehose events (sequenced commit log)
			CREATE TABLE IF NOT EXISTS firehose_events (
				seq INTEGER PRIMARY KEY AUTOINCREMENT,
				event_type TEXT NOT NULL,
				payload BLOB NOT NULL,
				created_at TEXT NOT NULL DEFAULT (datetime('now'))
			);

			CREATE INDEX IF NOT EXISTS idx_firehose_created_at ON firehose_events(created_at);

			-- Track blob references in records (populated during importRepo)
			CREATE TABLE IF NOT EXISTS record_blob (
				recordUri TEXT NOT NULL,
				blobCid TEXT NOT NULL,
				PRIMARY KEY (recordUri, blobCid)
			);

			CREATE INDEX IF NOT EXISTS idx_record_blob_cid ON record_blob(blobCid);

			-- Track successfully imported blobs (populated during uploadBlob)
			CREATE TABLE IF NOT EXISTS imported_blobs (
				cid TEXT PRIMARY KEY,
				size INTEGER NOT NULL,
				mimeType TEXT,
				createdAt TEXT NOT NULL DEFAULT (datetime('now'))
			);

			-- Collection name cache (for describeRepo)
			CREATE TABLE IF NOT EXISTS collections (
				collection TEXT PRIMARY KEY
			);
		`);

		// Migration: add email column for existing databases
		try {
			this.sql.exec("ALTER TABLE repo_state ADD COLUMN email TEXT");
		} catch {
			// Column already exists
		}
	}

	/**
	 * Get the current root CID of the repository.
	 */
	async getRoot(): Promise<Cid | null> {
		const rows = this.sql
			.exec("SELECT root_cid FROM repo_state WHERE id = 1")
			.toArray();
		if (rows.length === 0 || !rows[0]?.root_cid) {
			return null;
		}
		return parseCid(rows[0]!.root_cid as string);
	}

	/**
	 * Get the current revision string.
	 */
	async getRev(): Promise<string | null> {
		const rows = this.sql
			.exec("SELECT rev FROM repo_state WHERE id = 1")
			.toArray();
		return rows.length > 0 ? ((rows[0]!.rev as string) ?? null) : null;
	}

	/**
	 * Get the raw bytes for a block by CID.
	 */
	async getBytes(cid: Cid): Promise<Uint8Array | null> {
		const rows = this.sql
			.exec("SELECT bytes FROM blocks WHERE cid = ?", cid.toString())
			.toArray();
		if (rows.length === 0 || !rows[0]?.bytes) {
			return null;
		}
		// SQLite returns ArrayBuffer, convert to Uint8Array
		return new Uint8Array(rows[0]!.bytes as ArrayBuffer);
	}

	/**
	 * Check if a block exists.
	 */
	async has(cid: Cid): Promise<boolean> {
		const rows = this.sql
			.exec("SELECT 1 FROM blocks WHERE cid = ? LIMIT 1", cid.toString())
			.toArray();
		return rows.length > 0;
	}

	/**
	 * Get multiple blocks at once.
	 */
	async getBlocks(
		cids: Iterable<Cid>,
	): Promise<{ blocks: BlockMap; missing: Cid[] }> {
		const blocks = new BlockMap();
		const missing: Cid[] = [];

		for (const cid of cids) {
			const bytes = await this.getBytes(cid);
			if (bytes) {
				blocks.set(cid, bytes);
			} else {
				missing.push(cid);
			}
		}

		return { blocks, missing };
	}

	/**
	 * Store a single block.
	 */
	async putBlock(cid: Cid, block: Uint8Array, rev: string): Promise<void> {
		this.sql.exec(
			"INSERT OR REPLACE INTO blocks (cid, bytes, rev) VALUES (?, ?, ?)",
			cid.toString(),
			block,
			rev,
		);
	}

	/**
	 * Store multiple blocks at once.
	 */
	async putMany(blocks: BlockMap, rev: string): Promise<void> {
		this.insertBlocks(blocks, rev);
	}
	private insertBlocks(blocks: BlockMap, rev: string): void {
		for (const { cid, bytes } of blocks) {
			this.sql.exec(
				"INSERT OR REPLACE INTO blocks (cid, bytes, rev) VALUES (?, ?, ?)",
				cid.toString(),
				bytes,
				rev,
			);
		}
	}

	/**
	 * Update the repository root.
	 */
	async updateRoot(cid: Cid, rev: string): Promise<void> {
		this.sql.exec(
			"UPDATE repo_state SET root_cid = ?, rev = ? WHERE id = 1",
			cid.toString(),
			rev,
		);
	}

	/**
	 * Apply a commit atomically: add new blocks, remove old blocks, update root.
	 */
	async applyCommit(commit: CommitData): Promise<void> {
		this.store.transactionSync(() => this.writeCommit(commit));
	}
	private writeCommit(commit: CommitData): void {
		this.insertBlocks(commit.newBlocks, commit.rev);
		for (const cid of commit.removedCids)
			this.sql.exec("DELETE FROM blocks WHERE cid = ?", cid.toString());
		this.sql.exec(
			"UPDATE repo_state SET root_cid = ?, rev = ? WHERE id = 1",
			commit.cid.toString(),
			commit.rev,
		);
	}

	// A failed import must not destroy the last usable repository or its indexes.
	replaceRepo(
		commit: CommitData,
		collections: Set<string>,
		records: Map<string, string[]>,
	): void {
		this.store.transactionSync(() => {
			const state = this.sql
				.exec("SELECT root_cid, active FROM repo_state WHERE id = 1")
				.one();
			if (state.active && state.root_cid)
				throw new Error("Repository already exists");
			this.sql.exec(
				"DELETE FROM blocks; DELETE FROM collections; DELETE FROM record_blob;",
			);
			this.writeCommit(commit);
			for (const collection of collections) this.addCollection(collection);
			for (const [uri, cids] of records) this.addRecordBlobs(uri, cids);
		});
	}

	/**
	 * Get total storage size in bytes.
	 */
	async sizeInBytes(): Promise<number> {
		const rows = this.sql
			.exec("SELECT SUM(LENGTH(bytes)) as total FROM blocks")
			.toArray();
		return rows.length > 0 ? ((rows[0]!.total as number) ?? 0) : 0;
	}

	/**
	 * Clear all data (for testing).
	 */
	async destroy(): Promise<void> {
		this.sql.exec("DELETE FROM blocks");
		this.sql.exec(
			"UPDATE repo_state SET root_cid = NULL, rev = NULL WHERE id = 1",
		);
	}

	/**
	 * Count the number of blocks stored.
	 */
	async countBlocks(): Promise<number> {
		const rows = this.sql
			.exec("SELECT COUNT(*) as count FROM blocks")
			.toArray();
		return rows.length > 0 ? ((rows[0]!.count as number) ?? 0) : 0;
	}

	/**
	 * Get the activation state of the account.
	 */
	async getActive(): Promise<boolean> {
		const rows = this.sql
			.exec("SELECT active FROM repo_state WHERE id = 1")
			.toArray();
		return rows.length > 0 ? (rows[0]!.active as number) === 1 : true;
	}

	/**
	 * Set the activation state of the account.
	 */
	async setActive(active: boolean): Promise<void> {
		this.sql.exec(
			"UPDATE repo_state SET active = ? WHERE id = 1",
			active ? 1 : 0,
		);
	}

	// ============================================
	// Collection Cache Methods
	// ============================================

	/**
	 * Get all cached collection names.
	 */
	getCollections(): string[] {
		const rows = this.sql
			.exec("SELECT collection FROM collections ORDER BY collection")
			.toArray();
		return rows.map((row) => row.collection as string);
	}

	/**
	 * Add a collection name to the cache (no-op if already present).
	 */
	addCollection(collection: string): void {
		this.sql.exec(
			"INSERT OR IGNORE INTO collections (collection) VALUES (?)",
			collection,
		);
	}

	/**
	 * Remove a collection name from the cache (no-op if not present).
	 */
	removeCollection(collection: string): void {
		this.sql.exec("DELETE FROM collections WHERE collection = ?", collection);
	}

	/**
	 * Check if the collections cache has been populated.
	 */
	hasCollections(): boolean {
		const rows = this.sql.exec("SELECT 1 FROM collections LIMIT 1").toArray();
		return rows.length > 0;
	}

	// ============================================
	// Blob Tracking Methods
	// ============================================

	/**
	 * Add a blob reference from a record.
	 */
	addRecordBlob(recordUri: string, blobCid: string): void {
		this.sql.exec(
			"INSERT OR IGNORE INTO record_blob (recordUri, blobCid) VALUES (?, ?)",
			recordUri,
			blobCid,
		);
	}

	/**
	 * Add multiple blob references from a record.
	 */
	addRecordBlobs(recordUri: string, blobCids: string[]): void {
		for (const cid of blobCids) {
			this.addRecordBlob(recordUri, cid);
		}
	}

	/**
	 * Remove all blob references for a record.
	 */
	removeRecordBlobs(recordUri: string): void {
		this.sql.exec("DELETE FROM record_blob WHERE recordUri = ?", recordUri);
	}

	/**
	 * Track an imported blob.
	 */
	trackImportedBlob(cid: string, size: number, mimeType: string): void {
		this.sql.exec(
			"INSERT OR REPLACE INTO imported_blobs (cid, size, mimeType) VALUES (?, ?, ?)",
			cid,
			size,
			mimeType,
		);
	}

	/**
	 * Check if any record references a blob CID.
	 */
	isBlobReferenced(cid: string): boolean {
		const rows = this.sql
			.exec("SELECT 1 FROM record_blob WHERE blobCid = ? LIMIT 1", cid)
			.toArray();
		return rows.length > 0;
	}

	/**
	 * Check if a blob has been imported.
	 */
	isBlobImported(cid: string): boolean {
		const rows = this.sql
			.exec("SELECT 1 FROM imported_blobs WHERE cid = ? LIMIT 1", cid)
			.toArray();
		return rows.length > 0;
	}

	/**
	 * Count expected blobs (distinct blobs referenced by records).
	 */
	countExpectedBlobs(): number {
		const rows = this.sql
			.exec("SELECT COUNT(DISTINCT blobCid) as count FROM record_blob")
			.toArray();
		return rows.length > 0 ? ((rows[0]!.count as number) ?? 0) : 0;
	}

	/**
	 * Count imported blobs.
	 */
	countImportedBlobs(): number {
		const rows = this.sql
			.exec("SELECT COUNT(*) as count FROM imported_blobs")
			.toArray();
		return rows.length > 0 ? ((rows[0]!.count as number) ?? 0) : 0;
	}

	/**
	 * List blobs that are referenced but not yet imported.
	 */
	listMissingBlobs(
		limit: number = 500,
		cursor?: string,
	): { blobs: Array<{ cid: string; recordUri: string }>; cursor?: string } {
		const blobs: Array<{ cid: string; recordUri: string }> = [];

		// Get blobs referenced but not in imported_blobs
		const query = cursor
			? `SELECT rb.blobCid, rb.recordUri FROM record_blob rb
				 LEFT JOIN imported_blobs ib ON rb.blobCid = ib.cid
				 WHERE ib.cid IS NULL AND rb.blobCid > ?
				 ORDER BY rb.blobCid
				 LIMIT ?`
			: `SELECT rb.blobCid, rb.recordUri FROM record_blob rb
				 LEFT JOIN imported_blobs ib ON rb.blobCid = ib.cid
				 WHERE ib.cid IS NULL
				 ORDER BY rb.blobCid
				 LIMIT ?`;

		const rows = cursor
			? this.sql.exec(query, cursor, limit + 1).toArray()
			: this.sql.exec(query, limit + 1).toArray();

		for (const row of rows.slice(0, limit)) {
			blobs.push({
				cid: row.blobCid as string,
				recordUri: row.recordUri as string,
			});
		}

		const hasMore = rows.length > limit;
		const nextCursor = hasMore ? blobs[blobs.length - 1]?.cid : undefined;

		return { blobs, cursor: nextCursor };
	}

	/**
	 * Clear all blob tracking data (for testing).
	 */
	clearBlobTracking(): void {
		this.sql.exec("DELETE FROM record_blob");
		this.sql.exec("DELETE FROM imported_blobs");
	}
}
