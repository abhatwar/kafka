const kafka = require('../config/kafka');

const producer = kafka.producer();
let connected = false;

async function sendNotification(payload) {
  if (!connected) {
    await producer.connect();
    connected = true;
  }

  await producer.send({
    topic: 'notification-sent',
    messages: [{ value: JSON.stringify(payload) }],
  });

  console.log('📣 Notification sent:', payload);
}

module.exports = { sendNotification };
