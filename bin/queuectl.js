#!/usr/bin/env node

const QueueCTL = require('../src/cli');

const cli = new QueueCTL();
cli.run(process.argv);

