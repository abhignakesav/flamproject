const Worker = require('./worker');
const crypto = require('crypto');

// Simple UUID v4 generator
function generateUUID() {
  if (crypto.randomUUID) {
    return crypto.randomUUID();
  }
  // Fallback UUID v4 generator
  return 'xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx'.replace(/[xy]/g, function(c) {
    const r = Math.random() * 16 | 0;
    const v = c === 'x' ? r : (r & 0x3 | 0x8);
    return v.toString(16);
  });
}

class WorkerPool {
  constructor(db) {
    this.db = db;
    this.workers = new Map();
  }

  async startWorkers(count = 1) {
    const currentCount = this.workers.size;
    const toStart = Math.max(0, count - currentCount);

    if (toStart === 0) {
      console.log(`Already running ${currentCount} worker(s)`);
      return;
    }

    console.log(`Starting ${toStart} worker(s)...`);

    for (let i = 0; i < toStart; i++) {
      await this.startWorker();
    }
  }

  async startWorker() {
    const workerId = generateUUID();
    const worker = new Worker(this.db, workerId);
    
    this.workers.set(workerId, worker);
    
    // Start worker in background
    worker.start().catch((error) => {
      console.error(`Worker ${workerId} crashed:`, error);
      this.workers.delete(workerId);
    });

    return workerId;
  }

  async stopAllWorkers() {
    console.log(`Stopping ${this.workers.size} worker(s)...`);
    
    const stopPromises = Array.from(this.workers.values()).map(worker => 
      worker.stop().catch(error => {
        console.error(`Error stopping worker:`, error);
      })
    );

    await Promise.all(stopPromises);
    this.workers.clear();
    console.log('All workers stopped');
  }

  getWorkerCount() {
    return this.workers.size;
  }

  getActiveWorkers() {
    return Array.from(this.workers.keys());
  }
}

module.exports = WorkerPool;

