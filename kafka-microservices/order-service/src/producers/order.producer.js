const kafka = require('../config/kafka');

const producer = kafka.producer();

async function sendOrder(order) {
  await producer.connect();

  await producer.send({
    topic: 'order-created',
    messages: [{ value: JSON.stringify(order) }],
  });

  console.log("✅ Order sent to Kafka");
}

module.exports = { sendOrder };
