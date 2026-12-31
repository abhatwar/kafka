const express = require('express');
const { run } = require('./consumers/shipping.consumer');

const app = express();

app.get('/health', (req, res) => {
  res.json({ status: 'ok' });
});

const port = process.env.PORT || 3020;

app.listen(port, () => {
  console.log(`🚚 Shipping service running on ${port}`);
});

run().catch((err) => {
  console.error('Shipping consumer failed to start', err);
});
