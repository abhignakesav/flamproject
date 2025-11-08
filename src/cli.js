const { Command } = require('commander');
const chalk = require('chalk');
const JobDatabase = require('./database');
const WorkerPool = require('./worker-pool');

class QueueCTL {
  constructor() {
    this.db = new JobDatabase();
    this.workerPool = new WorkerPool(this.db);
    this.program = new Command();
    this.setupCommands();
  }

  setupCommands() {
    this.program
      .name('queuectl')
      .description('CLI-based background job queue system')
      .version('1.0.0');

    // Enqueue command
    this.program
      .command('enqueue')
      .description('Add a new job to the queue')
      .argument('<job>', 'Job JSON string')
      .action((jobStr) => {
        try {
          const job = JSON.parse(jobStr);
          
          if (!job.id || !job.command) {
            console.error(chalk.red('Error: Job must have "id" and "command" fields'));
            process.exit(1);
          }

          const existing = this.db.getJob(job.id);
          if (existing) {
            console.error(chalk.red(`Error: Job with id "${job.id}" already exists`));
            process.exit(1);
          }

          const created = this.db.createJob({
            id: job.id,
            command: job.command,
            max_retries: job.max_retries || parseInt(this.db.getConfig('max_retries')) || 3
          });

          console.log(chalk.green(`✓ Job "${created.id}" enqueued successfully`));
          console.log(chalk.gray(`  Command: ${created.command}`));
          console.log(chalk.gray(`  Max retries: ${created.max_retries}`));
          this.db.close();
        } catch (error) {
          console.error(chalk.red(`Error: ${error.message}`));
          this.db.close();
          process.exit(1);
        }
      });

    // Worker commands
    const workerCmd = this.program
      .command('worker')
      .description('Manage worker processes');

    workerCmd
      .command('start')
      .description('Start worker processes')
      .option('-c, --count <number>', 'Number of workers to start', '1')
      .action(async (options) => {
        try {
          const count = parseInt(options.count) || 1;
          if (count < 1 || count > 10) {
            console.error(chalk.red('Error: Worker count must be between 1 and 10'));
            process.exit(1);
          }

          await this.workerPool.startWorkers(count);
          console.log(chalk.green(`✓ Started ${count} worker(s)`));
          console.log(chalk.yellow('Workers are running. Use "queuectl worker stop" to stop them.'));
          
          process.on('SIGINT', async () => {
            await this.workerPool.stopAllWorkers();
            this.db.close();
            process.exit(0);
          });

          process.on('SIGTERM', async () => {
            await this.workerPool.stopAllWorkers();
            this.db.close();
            process.exit(0);
          });

          setInterval(() => {}, 1000);
        } catch (error) {
          console.error(chalk.red(`Error: ${error.message}`));
          this.db.close();
          process.exit(1);
        }
      });

    workerCmd
      .command('stop')
      .description('Stop all running workers')
      .action(async () => {
        try {
          const activeWorkers = this.db.getActiveWorkers();
          if (activeWorkers.length === 0) {
            console.log(chalk.yellow('No active workers found'));
            this.db.close();
            return;
          }

          await this.workerPool.stopAllWorkers();
          activeWorkers.forEach(worker => {
            this.db.removeWorker(worker.id);
          });

          console.log(chalk.green('✓ All workers stopped'));
          this.db.close();
        } catch (error) {
          console.error(chalk.red(`Error: ${error.message}`));
          this.db.close();
          process.exit(1);
        }
      });

    // Status command
    this.program
      .command('status')
      .description('Show summary of job states and active workers')
      .action(() => {
        try {
          const stats = this.db.getJobStats();
          const activeWorkers = this.db.getActiveWorkers();
          const config = this.db.getAllConfig();

          console.log(chalk.bold('\n📊 Queue Status\n'));
          
          // Job statistics
          console.log('Jobs by State:');
          const states = ['pending', 'processing', 'completed', 'failed', 'dead'];
          states.forEach(state => {
            const stat = stats.find(s => s.state === state);
            const count = stat ? parseInt(stat.count) : 0;
            console.log(`  ${state}: ${count}`);
          });
          
          // Workers
          console.log(chalk.bold('\n👷 Active Workers\n'));
          if (activeWorkers.length === 0) {
            console.log(chalk.gray('  No active workers'));
          } else {
            activeWorkers.forEach(worker => {
              console.log(`  ID: ${worker.id.substring(0, 8)}...`);
              console.log(`    PID: ${worker.pid}`);
              console.log(`    Jobs Processed: ${worker.jobs_processed}`);
              console.log(`    Last Heartbeat: ${new Date(worker.last_heartbeat).toLocaleString()}\n`);
            });
          }

          // Configuration
          console.log(chalk.bold('⚙️  Configuration\n'));
          config.forEach(c => {
            console.log(`  ${c.key}: ${c.value}`);
          });

          this.db.close();
        } catch (error) {
          console.error(chalk.red(`Error: ${error.message}`));
          this.db.close();
          process.exit(1);
        }
      });

    // List command
    this.program
      .command('list')
      .description('List jobs by state')
      .option('-s, --state <state>', 'Filter by state', 'all')
      .option('-l, --limit <number>', 'Limit results', '20')
      .action((options) => {
        try {
          let jobs;
          if (options.state === 'all') {
            jobs = this.db.getAllJobs(parseInt(options.limit));
          } else {
            jobs = this.db.getJobsByState(options.state, parseInt(options.limit));
          }

          if (jobs.length === 0) {
            console.log(chalk.yellow(`No jobs found${options.state !== 'all' ? ` with state "${options.state}"` : ''}`));
            this.db.close();
            return;
          }

          console.log(chalk.bold(`\n📋 Jobs (${jobs.length} shown)\n`));
          
          jobs.forEach(job => {
            console.log(`ID: ${job.id}`);
            console.log(`  Command: ${job.command.substring(0, 50)}${job.command.length > 50 ? '...' : ''}`);
            console.log(`  State: ${job.state}`);
            console.log(`  Attempts: ${job.attempts}/${job.max_retries}`);
            console.log(`  Created: ${new Date(job.created_at).toLocaleString()}\n`);
          });

          this.db.close();
        } catch (error) {
          console.error(chalk.red(`Error: ${error.message}`));
          this.db.close();
          process.exit(1);
        }
      });

    // DLQ commands
    const dlqCmd = this.program
      .command('dlq')
      .description('Manage Dead Letter Queue');

    dlqCmd
      .command('list')
      .description('List all jobs in Dead Letter Queue')
      .action(() => {
        try {
          const deadJobs = this.db.getJobsByState('dead');
          
          if (deadJobs.length === 0) {
            console.log(chalk.yellow('No jobs in Dead Letter Queue'));
            this.db.close();
            return;
          }

          console.log(chalk.bold(`\n💀 Dead Letter Queue (${deadJobs.length} jobs)\n`));
          
          deadJobs.forEach(job => {
            console.log(`ID: ${job.id}`);
            console.log(`  Command: ${job.command.substring(0, 40)}${job.command.length > 40 ? '...' : ''}`);
            console.log(`  Attempts: ${job.attempts}/${job.max_retries}`);
            console.log(`  Error: ${(job.error_message || 'Unknown').substring(0, 50)}${job.error_message && job.error_message.length > 50 ? '...' : ''}`);
            console.log(`  Failed: ${new Date(job.updated_at).toLocaleString()}\n`);
          });

          this.db.close();
        } catch (error) {
          console.error(chalk.red(`Error: ${error.message}`));
          this.db.close();
          process.exit(1);
        }
      });

    dlqCmd
      .command('retry')
      .description('Retry a job from Dead Letter Queue')
      .argument('<job-id>', 'Job ID to retry')
      .action((jobId) => {
        try {
          const job = this.db.getJob(jobId);
          
          if (!job) {
            console.error(chalk.red(`Error: Job "${jobId}" not found`));
            this.db.close();
            process.exit(1);
          }

          if (job.state !== 'dead') {
            console.error(chalk.red(`Error: Job "${jobId}" is not in Dead Letter Queue`));
            this.db.close();
            process.exit(1);
          }

          this.db.resetJobForRetry(jobId);
          console.log(chalk.green(`✓ Job "${jobId}" moved back to pending queue`));
          this.db.close();
        } catch (error) {
          console.error(chalk.red(`Error: ${error.message}`));
          this.db.close();
          process.exit(1);
        }
      });

    // Config commands
    const configCmd = this.program
      .command('config')
      .description('Manage configuration');

    configCmd
      .command('set')
      .description('Set a configuration value')
      .argument('<key>', 'Configuration key (max-retries, backoff-base)')
      .argument('<value>', 'Configuration value')
      .action((key, value) => {
        try {
          const normalizedKey = key.replace(/-/g, '_');
          
          if (normalizedKey === 'max_retries') {
            const num = parseInt(value);
            if (isNaN(num) || num < 1 || num > 10) {
              console.error(chalk.red('Error: max-retries must be between 1 and 10'));
              this.db.close();
              process.exit(1);
            }
          } else if (normalizedKey === 'backoff_base') {
            const num = parseFloat(value);
            if (isNaN(num) || num < 1 || num > 10) {
              console.error(chalk.red('Error: backoff-base must be between 1 and 10'));
              this.db.close();
              process.exit(1);
            }
          } else {
            console.error(chalk.red(`Error: Unknown configuration key "${key}"`));
            this.db.close();
            process.exit(1);
          }

          this.db.setConfig(normalizedKey, value);
          console.log(chalk.green(`✓ Configuration "${key}" set to "${value}"`));
          this.db.close();
        } catch (error) {
          console.error(chalk.red(`Error: ${error.message}`));
          this.db.close();
          process.exit(1);
        }
      });

    configCmd
      .command('get')
      .description('Get configuration value(s)')
      .argument('[key]', 'Configuration key (optional)')
      .action((key) => {
        try {
          if (key) {
            const normalizedKey = key.replace(/-/g, '_');
            const value = this.db.getConfig(normalizedKey);
            if (value === null) {
              console.error(chalk.red(`Error: Configuration key "${key}" not found`));
              this.db.close();
              process.exit(1);
            }
            console.log(`${key}: ${value}`);
          } else {
            const config = this.db.getAllConfig();
            if (config.length === 0) {
              console.log(chalk.yellow('No configuration found'));
              this.db.close();
              return;
            }
            
            config.forEach(c => {
              console.log(`${c.key.replace(/_/g, '-')}: ${c.value}`);
            });
          }
          this.db.close();
        } catch (error) {
          console.error(chalk.red(`Error: ${error.message}`));
          this.db.close();
          process.exit(1);
        }
      });
  }

  async run(args) {
    await this.program.parseAsync(args);
  }
}

module.exports = QueueCTL;
