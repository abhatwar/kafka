const kafka = require('../config/kafka');

const consumer = kafka.consumer({ groupId: 'shipping-group' });

async function run() {
  try {
    await consumer.connect();
    console.log('✅ Shipping consumer connected');

    await consumer.subscribe({ topic: 'notification-sent', fromBeginning: true });
    console.log('✅ Subscribed to notification-sent');

    await consumer.run({
      eachMessage: async ({ message }) => {
        const payload = JSON.parse(message.value.toString());
        console.log('🚚 Shipping event received:', payload);
      },
    });
  } catch (err) {
    console.error('Shipping consumer error', err);
    throw err;
  }
}

module.exports = { run };
