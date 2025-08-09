// @ts-check
const base = require('@playwright/test');
const path = require('path');

/**
 * @type {import('@playwright/test').PlaywrightTestConfig}
 */
const config = {
  timeout: 30000,
  globalSetup: path.join(__dirname, 'global-setup.js'),
  use: {
    baseURL: 'http://localhost:5000',
    storageState: path.join(__dirname, 'storage-state.json'),
  },
};

module.exports = config;
