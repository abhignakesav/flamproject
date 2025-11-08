const { exec } = require('child_process');
const { promisify } = require('util');
const fs = require('fs');
const path = require('path');

const execAsync = promisify(exec);
const QUEUECTL = path.join(__dirname, '..', 'bin', 'queuectl.js');

// Simple sleep function
const sleep = (ms) => new Promise(resolve => setTimeout(resolve, ms));

// Run CLI command
async function runCommand(command) {
  try {
    const { stdout } = await execAsync(`node ${QUEUECTL} ${command}`);
    return { success: true, stdout };
  } catch (error) {
    return { success: false, stdout: error.stdout || '', error: error.message };
  }
}

// Cleanup database
function cleanup() {
  const dbPath = path.join(__dirname, '..', 'data', 'queuectl.db');
  if (fs.existsSync(dbPath)) {
    fs.unlinkSync(dbPath);
  }
}

// Test 1: Basic job enqueue
async function testEnqueue() {
  console.log('\n[Test 1] Enqueue job...');
  const result = await runCommand('enqueue \'{"id":"test1","command":"echo hello"}\'');
  if (result.success && result.stdout.includes('enqueued')) {
    console.log('✓ Passed');
    return true;
  }
  console.log('✗ Failed');
  return false;
}

// Test 2: Job execution with worker
async function testExecution() {
  console.log('\n[Test 2] Job execution...');
  
  // Start worker in background
  const worker = exec(`node ${QUEUECTL} worker start --count 1`);
  await sleep(2000);
  
  // Enqueue job
  await runCommand('enqueue \'{"id":"test2","command":"echo test"}\'');
  await sleep(5000);
  
  // Check if completed
  const status = await runCommand('list --state completed');
  worker.kill();
  await sleep(1000);
  await runCommand('worker stop');
  
  if (status.stdout.includes('test2')) {
    console.log('✓ Passed');
    return true;
  }
  console.log('✗ Failed');
  return false;
}

// Test 3: Retry mechanism
async function testRetry() {
  console.log('\n[Test 3] Retry mechanism...');
  
  await runCommand('config set max-retries 2');
  await runCommand('config set backoff-base 2');
  
  const worker = exec(`node ${QUEUECTL} worker start --count 1`);
  await sleep(2000);
  
  // Enqueue failing job
  await runCommand('enqueue \'{"id":"test3","command":"invalid-cmd-xyz"}\'');
  await sleep(15000); // Wait for retries
  
  const dlq = await runCommand('dlq list');
  worker.kill();
  await sleep(1000);
  await runCommand('worker stop');
  
  if (dlq.stdout.includes('test3')) {
    console.log('✓ Passed');
    return true;
  }
  console.log('✗ Failed');
  return false;
}

// Test 4: Multiple workers
async function testMultipleWorkers() {
  console.log('\n[Test 4] Multiple workers...');
  
  const worker = exec(`node ${QUEUECTL} worker start --count 3`);
  await sleep(2000);
  
  // Enqueue multiple jobs
  for (let i = 0; i < 5; i++) {
    await runCommand(`enqueue '{"id":"test4-${i}","command":"echo job${i}"}'`);
  }
  
  await sleep(8000);
  
  const completed = await runCommand('list --state completed');
  worker.kill();
  await sleep(1000);
  await runCommand('worker stop');
  
  const count = (completed.stdout.match(/test4-/g) || []).length;
  if (count >= 3) {
    console.log('✓ Passed');
    return true;
  }
  console.log('✗ Failed');
  return false;
}

// Test 5: DLQ functionality
async function testDLQ() {
  console.log('\n[Test 5] Dead Letter Queue...');
  
  const dlqList = await runCommand('dlq list');
  if (dlqList.success) {
    console.log('✓ Passed');
    return true;
  }
  console.log('✗ Failed');
  return false;
}

// Test 6: Job persistence
async function testPersistence() {
  console.log('\n[Test 6] Job persistence...');
  
  await runCommand('enqueue \'{"id":"test6","command":"echo persist"}\'');
  
  const list1 = await runCommand('list');
  if (!list1.stdout.includes('test6')) {
    console.log('✗ Failed');
    return false;
  }
  
  // Check again (simulates restart)
  const list2 = await runCommand('list');
  if (list2.stdout.includes('test6')) {
    console.log('✓ Passed');
    return true;
  }
  console.log('✗ Failed');
  return false;
}

// Test 7: Configuration
async function testConfig() {
  console.log('\n[Test 7] Configuration...');
  
  await runCommand('config set max-retries 5');
  await runCommand('config set backoff-base 3');
  
  const retries = await runCommand('config get max-retries');
  const backoff = await runCommand('config get backoff-base');
  
  if (retries.stdout.includes('5') && backoff.stdout.includes('3')) {
    console.log('✓ Passed');
    return true;
  }
  console.log('✗ Failed');
  return false;
}

// Run all tests
async function main() {
  console.log('Starting validation tests...\n');
  
  cleanup();
  
  const tests = [
    { name: 'Enqueue', fn: testEnqueue },
    { name: 'Execution', fn: testExecution },
    { name: 'Retry', fn: testRetry },
    { name: 'Multiple Workers', fn: testMultipleWorkers },
    { name: 'DLQ', fn: testDLQ },
    { name: 'Persistence', fn: testPersistence },
    { name: 'Configuration', fn: testConfig }
  ];
  
  const results = [];
  for (const test of tests) {
    try {
      const passed = await test.fn();
      results.push({ name: test.name, passed });
    } catch (error) {
      console.log(`✗ Error: ${error.message}`);
      results.push({ name: test.name, passed: false });
    }
  }
  
  // Summary
  console.log('\n=== Test Summary ===');
  let passed = 0;
  results.forEach(r => {
    console.log(r.passed ? `✓ ${r.name}` : `✗ ${r.name}`);
    if (r.passed) passed++;
  });
  
  console.log(`\n${passed}/${results.length} tests passed`);
  
  cleanup();
  process.exit(passed === results.length ? 0 : 1);
}

main().catch(error => {
  console.error('Fatal error:', error);
  process.exit(1);
});
