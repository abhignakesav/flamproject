#!/usr/bin/env node

const QueueCTL = require('./cli');

const cli = new QueueCTL();
cli.run(process.argv);

