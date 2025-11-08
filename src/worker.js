const { exec } = require('child_process');
const { promisify } = require('util');
const path = require('path');

const execAsync = promisify(exec);

class Worker {
  constructor(db, workerId, options = {}) {
    this.db = db;
    this.workerId = workerId;
    this.processId = process.pid;
    this.running = false;
    this.pollInterval = options.pollInterval || 2000; // 2 seconds
    this.timeout = options.timeout || 300000; // 5 minutes default
    this.currentJob = null;
    this.heartbeatInterval = null;
    this.pollTimer = null;
  }

  async start() {
    this.running = true;
    this.db.registerWorker(this.workerId, this.processId);
    
    // Start heartbeat
    this.heartbeatInterval = setInterval(() => {
      this.db.updateWorkerHeartbeat(this.workerId);
    }, 10000); // Heartbeat every 10 seconds

    // Cleanup stale locks on start
    this.db.cleanupStaleLocks();

    console.log(`Worker ${this.workerId} started (PID: ${this.processId})`);
    await this.poll();
  }

  async poll() {
    if (!this.running) return;

    try {
      // Update heartbeat
      this.db.updateWorkerHeartbeat(this.workerId);

      // Cleanup stale locks periodically
      if (Math.random() < 0.1) { // 10% chance per poll
        this.db.cleanupStaleLocks();
      }

      // Get next pending job
      const jobs = this.db.getPendingJobs(1);
      
      if (jobs.length > 0) {
        const job = jobs[0];
        
        // Try to lock the job
        const locked = this.db.lockJob(job.id, this.workerId);
        
        if (locked) {
          this.currentJob = job;
          await this.processJob(job);
          this.currentJob = null;
        }
      }

      // Schedule next poll
      if (this.running) {
        this.pollTimer = setTimeout(() => this.poll(), this.pollInterval);
      }
    } catch (error) {
      console.error(`Worker ${this.workerId} error:`, error.message);
      if (this.running) {
        this.pollTimer = setTimeout(() => this.poll(), this.pollInterval);
      }
    }
  }

  async processJob(job) {
    console.log(`Worker ${this.workerId} processing job ${job.id}: ${job.command}`);
    
    try {
      // Execute the command with timeout
      const result = await this.executeCommand(job.command, job.id);
      
      if (result.success) {
        this.db.completeJob(job.id);
        this.db.incrementWorkerJobs(this.workerId);
        console.log(`Worker ${this.workerId} completed job ${job.id}`);
      } else {
        // Job failed - will be handled by failJob
        this.db.failJob(job.id, result.error || 'Command execution failed', true);
        this.db.incrementWorkerJobs(this.workerId);
        console.log(`Worker ${this.workerId} failed job ${job.id}: ${result.error}`);
      }
    } catch (error) {
      // Unexpected error during execution
      this.db.failJob(job.id, error.message || 'Unexpected error', true);
      this.db.incrementWorkerJobs(this.workerId);
      console.error(`Worker ${this.workerId} error processing job ${job.id}:`, error.message);
    }
  }

  async executeCommand(command, jobId) {
    return new Promise((resolve) => {
      const startTime = Date.now();
      const childProcess = exec(command, {
        timeout: this.timeout,
        maxBuffer: 10 * 1024 * 1024 // 10MB
      }, (error, stdout, stderr) => {
        const duration = Date.now() - startTime;
        
        if (error) {
          // Command failed or timed out
          resolve({
            success: false,
            error: error.message || stderr || 'Command failed',
            exitCode: error.code || 1,
            stdout,
            stderr,
            duration
          });
        } else {
          // Command succeeded
          resolve({
            success: true,
            stdout,
            stderr,
            exitCode: 0,
            duration
          });
        }
      });

      // Handle process signals for graceful shutdown
      process.on('SIGTERM', () => {
        childProcess.kill('SIGTERM');
      });
      
      process.on('SIGINT', () => {
        childProcess.kill('SIGINT');
      });
    });
  }

  async stop() {
    console.log(`Worker ${this.workerId} stopping...`);
    this.running = false;

    if (this.heartbeatInterval) {
      clearInterval(this.heartbeatInterval);
    }

    if (this.pollTimer) {
      clearTimeout(this.pollTimer);
    }

    // If there's a current job, wait for it to complete
    if (this.currentJob) {
      console.log(`Worker ${this.workerId} waiting for current job to complete...`);
      let waitCount = 0;
      while (this.currentJob && waitCount < 300) { // Wait up to 5 minutes
        await new Promise(resolve => setTimeout(resolve, 1000));
        waitCount++;
      }
    }

    // Remove worker from database
    this.db.removeWorker(this.workerId);
    console.log(`Worker ${this.workerId} stopped`);
  }

  async gracefulShutdown() {
    await this.stop();
    process.exit(0);
  }
}

module.exports = Worker;

