const kafka = require('../config/kafka');

const producer = kafka.producer();
let connected = false;

async function sendPaymentProcessed(payload) {
  if (!connected) {
    await producer.connect();
    connected = true;
  }

  await producer.send({
    topic: 'payment-processed',
    messages: [{ value: JSON.stringify(payload) }],
  });

  console.log('💸 Payment processed:', payload);
}

module.exports = { sendPaymentProcessed };
