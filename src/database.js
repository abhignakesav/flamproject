const Database = require('better-sqlite3');
const path = require('path');
const fs = require('fs');

class JobDatabase {
  constructor(dbPath = null) {
    // Use data directory in project root or user's home directory
    const dataDir = dbPath || path.join(process.cwd(), 'data');
    if (!fs.existsSync(dataDir)) {
      fs.mkdirSync(dataDir, { recursive: true });
    }
    
    const dbFile = path.join(dataDir, 'queuectl.db');
    this.db = new Database(dbFile);
    this.db.pragma('journal_mode = WAL'); // Better concurrency
    this.initializeTables();
  }

  initializeTables() {
    // Jobs table
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS jobs (
        id TEXT PRIMARY KEY,
        command TEXT NOT NULL,
        state TEXT NOT NULL DEFAULT 'pending',
        attempts INTEGER NOT NULL DEFAULT 0,
        max_retries INTEGER NOT NULL DEFAULT 3,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        completed_at TEXT,
        error_message TEXT,
        retry_at TEXT,
        worker_id TEXT,
        locked_at TEXT
      );

      CREATE INDEX IF NOT EXISTS idx_jobs_state ON jobs(state);
      CREATE INDEX IF NOT EXISTS idx_jobs_retry_at ON jobs(retry_at);
      CREATE INDEX IF NOT EXISTS idx_jobs_worker_id ON jobs(worker_id);
    `);

    // Configuration table
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS config (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL,
        updated_at TEXT NOT NULL
      );
    `);

    // Workers table for tracking active workers
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS workers (
        id TEXT PRIMARY KEY,
        pid INTEGER NOT NULL,
        started_at TEXT NOT NULL,
        last_heartbeat TEXT NOT NULL,
        jobs_processed INTEGER DEFAULT 0
      );
    `);

    // Initialize default config
    this.initializeDefaultConfig();
  }

  initializeDefaultConfig() {
    const existing = this.db.prepare('SELECT COUNT(*) as count FROM config').get();
    if (existing.count === 0) {
      const now = new Date().toISOString();
      const stmt = this.db.prepare('INSERT INTO config (key, value, updated_at) VALUES (?, ?, ?)');
      stmt.run('max_retries', '3', now);
      stmt.run('backoff_base', '2', now);
    }
  }

  // Job operations
  createJob(job) {
    const now = new Date().toISOString();
    const stmt = this.db.prepare(`
      INSERT INTO jobs (id, command, state, attempts, max_retries, created_at, updated_at)
      VALUES (?, ?, 'pending', 0, ?, ?, ?)
    `);
    stmt.run(job.id, job.command, job.max_retries || 3, now, now);
    return this.getJob(job.id);
  }

  getJob(id) {
    const stmt = this.db.prepare('SELECT * FROM jobs WHERE id = ?');
    return stmt.get(id);
  }

  getJobsByState(state, limit = null) {
    let query = 'SELECT * FROM jobs WHERE state = ? ORDER BY created_at DESC';
    if (limit) {
      query += ` LIMIT ${limit}`;
    }
    const stmt = this.db.prepare(query);
    return stmt.all(state);
  }

  getAllJobs(limit = null) {
    let query = 'SELECT * FROM jobs ORDER BY created_at DESC';
    if (limit) {
      query += ` LIMIT ${limit}`;
    }
    const stmt = this.db.prepare(query);
    return stmt.all();
  }

  getPendingJobs(limit = 10) {
    const now = new Date().toISOString();
    const stmt = this.db.prepare(`
      SELECT * FROM jobs 
      WHERE state IN ('pending', 'failed')
        AND (retry_at IS NULL OR retry_at <= ?)
        AND (worker_id IS NULL OR locked_at IS NULL)
      ORDER BY created_at ASC
      LIMIT ?
    `);
    return stmt.all(now, limit);
  }

  lockJob(jobId, workerId) {
    const now = new Date().toISOString();
    // Lock jobs that are pending or failed (retryable)
    const stmt = this.db.prepare(`
      UPDATE jobs 
      SET state = 'processing', worker_id = ?, locked_at = ?, updated_at = ?
      WHERE id = ? AND state IN ('pending', 'failed') 
        AND (worker_id IS NULL OR locked_at IS NULL)
    `);
    const result = stmt.run(workerId, now, now, jobId);
    return result.changes > 0;
  }

  completeJob(jobId) {
    const now = new Date().toISOString();
    const stmt = this.db.prepare(`
      UPDATE jobs 
      SET state = 'completed', completed_at = ?, updated_at = ?, worker_id = NULL, locked_at = NULL
      WHERE id = ?
    `);
    stmt.run(now, now, jobId);
  }

  failJob(jobId, errorMessage, shouldRetry = true) {
    const job = this.getJob(jobId);
    if (!job) return null;

    const now = new Date().toISOString();
    const attempts = job.attempts + 1;
    const maxRetries = parseInt(this.getConfig('max_retries')) || job.max_retries;

    if (shouldRetry && attempts < maxRetries) {
      // Calculate exponential backoff
      const backoffBase = parseFloat(this.getConfig('backoff_base')) || 2;
      const delaySeconds = Math.pow(backoffBase, attempts);
      const retryAt = new Date(Date.now() + delaySeconds * 1000).toISOString();

      const stmt = this.db.prepare(`
        UPDATE jobs 
        SET state = 'failed', attempts = ?, error_message = ?, retry_at = ?, 
            updated_at = ?, worker_id = NULL, locked_at = NULL
        WHERE id = ?
      `);
      stmt.run(attempts, errorMessage, retryAt, now, jobId);
    } else {
      // Move to DLQ
      const stmt = this.db.prepare(`
        UPDATE jobs 
        SET state = 'dead', attempts = ?, error_message = ?, updated_at = ?,
            worker_id = NULL, locked_at = NULL
        WHERE id = ?
      `);
      stmt.run(attempts, errorMessage, now, jobId);
    }
    return this.getJob(jobId);
  }

  resetJobForRetry(jobId) {
    const now = new Date().toISOString();
    const stmt = this.db.prepare(`
      UPDATE jobs 
      SET state = 'pending', retry_at = NULL, error_message = NULL, 
          attempts = 0, updated_at = ?, worker_id = NULL, locked_at = NULL
      WHERE id = ?
    `);
    stmt.run(now, jobId);
  }

  getJobStats() {
    const stmt = this.db.prepare(`
      SELECT 
        state,
        COUNT(*) as count
      FROM jobs
      GROUP BY state
    `);
    return stmt.all();
  }

  // Configuration operations
  getConfig(key) {
    const stmt = this.db.prepare('SELECT value FROM config WHERE key = ?');
    const result = stmt.get(key);
    return result ? result.value : null;
  }

  setConfig(key, value) {
    const now = new Date().toISOString();
    const stmt = this.db.prepare(`
      INSERT INTO config (key, value, updated_at) 
      VALUES (?, ?, ?)
      ON CONFLICT(key) DO UPDATE SET value = ?, updated_at = ?
    `);
    stmt.run(key, value, now, value, now);
  }

  getAllConfig() {
    const stmt = this.db.prepare('SELECT * FROM config');
    return stmt.all();
  }

  // Worker operations
  registerWorker(workerId, pid) {
    const now = new Date().toISOString();
    const stmt = this.db.prepare(`
      INSERT OR REPLACE INTO workers (id, pid, started_at, last_heartbeat, jobs_processed)
      VALUES (?, ?, ?, ?, 0)
    `);
    stmt.run(workerId, pid, now, now);
  }

  updateWorkerHeartbeat(workerId) {
    const now = new Date().toISOString();
    const stmt = this.db.prepare(`
      UPDATE workers SET last_heartbeat = ? WHERE id = ?
    `);
    stmt.run(now, workerId);
  }

  incrementWorkerJobs(workerId) {
    const stmt = this.db.prepare(`
      UPDATE workers SET jobs_processed = jobs_processed + 1 WHERE id = ?
    `);
    stmt.run(workerId);
  }

  getActiveWorkers() {
    // Workers are considered active if they've heartbeated in the last 60 seconds
    const sixtySecondsAgo = new Date(Date.now() - 60000).toISOString();
    const stmt = this.db.prepare(`
      SELECT * FROM workers WHERE last_heartbeat > ?
    `);
    return stmt.all(sixtySecondsAgo);
  }

  removeWorker(workerId) {
    const stmt = this.db.prepare('DELETE FROM workers WHERE id = ?');
    stmt.run(workerId);
  }

  cleanupStaleLocks() {
    // Release locks from dead workers (older than 5 minutes)
    const fiveMinutesAgo = new Date(Date.now() - 5 * 60 * 1000).toISOString();
    const stmt = this.db.prepare(`
      UPDATE jobs 
      SET state = 'pending', worker_id = NULL, locked_at = NULL
      WHERE state = 'processing' AND locked_at < ?
    `);
    return stmt.run(fiveMinutesAgo).changes;
  }

  close() {
    this.db.close();
  }
}

module.exports = JobDatabase;

