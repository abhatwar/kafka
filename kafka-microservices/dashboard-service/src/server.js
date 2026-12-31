const path = require('path');
const express = require('express');
const kafka = require('./config/kafka');

const app = express();
const port = process.env.PORT || 3030;

app.use(express.static(path.join(__dirname, '..', 'public')));

app.get('/health', (req, res) => {
  res.json({ status: 'ok' });
});

const clients = new Set();
const recentEvents = [];
const maxRecentEvents = 100;
let nextEventSequence = 0;

function sendEvent(res, event) {
  res.write(`id: ${event.sequence}\n`);
  res.write(`event: kafka\n`);
  res.write(`data: ${JSON.stringify(event)}\n\n`);
}

app.get('/events', (req, res) => {
  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders();

  clients.add(res);
  res.write(`event: hello\n`);
  res.write(`data: ${JSON.stringify({ message: 'connected' })}\n\n`);

  const lastEventId = Number(req.get('Last-Event-ID')) || 0;
  for (const event of recentEvents) {
    if (event.sequence > lastEventId) {
      sendEvent(res, event);
    }
  }

  req.on('close', () => {
    clients.delete(res);
  });
});

app.listen(port, () => {
  console.log(`Dashboard service running on ${port}`);
});

const consumer = kafka.consumer({ groupId: `dashboard-group-${port}` });

async function runConsumer() {
  try {
    await consumer.connect();
    console.log('Dashboard consumer connected');

    await consumer.subscribe({ topic: 'order-created', fromBeginning: true });
    await consumer.subscribe({ topic: 'payment-processed', fromBeginning: true });
    await consumer.subscribe({ topic: 'notification-sent', fromBeginning: true });
    console.log('Subscribed to order-created, payment-processed, and notification-sent');

    await consumer.run({
      eachMessage: async ({ topic, message }) => {
        let payload;
        try {
          payload = JSON.parse(message.value.toString());
        } catch (err) {
          payload = { raw: message.value.toString() };
        }

        const event = {
          sequence: ++nextEventSequence,
          topic,
          payload,
          timestamp: new Date().toISOString(),
        };

        recentEvents.push(event);
        if (recentEvents.length > maxRecentEvents) {
          recentEvents.shift();
        }

        for (const client of clients) {
          sendEvent(client, event);
        }
      },
    });
  } catch (err) {
    console.error('Dashboard consumer error', err);
  }
}

runConsumer();
