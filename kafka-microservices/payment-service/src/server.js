const express = require('express');
const { run } = require('./consumers/payment.consumer');

const app = express();

app.get('/health', (req, res) => {
	res.json({ status: 'ok' });
});

const port = process.env.PORT || 3000;

app.listen(port, () => {
	console.log(`💰 Payment service running on ${port}`);
});

run().catch((err) => {
	console.error('Payment consumer failed to start', err);
});


