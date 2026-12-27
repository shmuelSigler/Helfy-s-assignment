const { readFileSync } = require('node:fs');
const { setTimeout: delay } = require('node:timers/promises');

const url = 'http://connect:8083/connectors/shop-cdc';
const config = JSON.parse(readFileSync(`${__dirname}/shop.json`, 'utf8'));

async function request(path, options) {
  const response = await fetch(`${url}${path}`, {
    ...options,
    signal: AbortSignal.timeout(15000)
  });
  if (!response.ok) {
    throw new Error(`${response.status}: ${await response.text()}`);
  }
  return response.json();
}

async function register() {
  for (let attempt = 1; attempt <= 30; attempt++) {
    try {
      await request('/config', {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(config)
      });
      break;
    } catch (error) {
      if (attempt === 30) throw error;
      console.error(`Connector registration attempt ${attempt}: ${error.message}`);
      await delay(2000);
    }
  }

  for (let attempt = 1; attempt <= 60; attempt++) {
    try {
      const status = await request('/status');
      if (status.connector.state === 'RUNNING' &&
          status.tasks.length === 1 && status.tasks.every(task => task.state === 'RUNNING')) {
        console.log('shop-cdc is running');
        return;
      }
      console.error(`Waiting for shop-cdc: ${JSON.stringify(status)}`);
    } catch (error) {
      console.error(`Waiting for shop-cdc: ${error.message}`);
    }
    await delay(2000);
  }
  throw new Error('shop-cdc did not become ready');
}

register().catch(error => {
  console.error(error.message);
  process.exitCode = 1;
});
