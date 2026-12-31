const kafka = require('../config/kafka');
const { sendNotification } = require('../producers/notification.producer');
const { sendPaymentProcessed } = require('../producers/payment.producer');

const consumer = kafka.consumer({ groupId: 'payment-group' });

async function run() {
  try {
    await consumer.connect();
    console.log('✅ Payment consumer connected');

    await consumer.subscribe({ topic: 'order-created', fromBeginning: true });
    console.log('✅ Subscribed to order-created');

    await consumer.run({
      eachMessage: async ({ message }) => {
        const order = JSON.parse(message.value.toString());
        console.log('💳 Processing payment:', order);

        const paymentEvent = {
          orderId: order.orderId,
          amount: order.amount,
          status: 'PAID',
          processedAt: new Date().toISOString(),
        };

        await sendPaymentProcessed(paymentEvent);

        const notification = {
          orderId: order.orderId,
          status: 'PAID',
          amount: order.amount,
        };

        await sendNotification(notification);
      },
    });
  } catch (err) {
    console.error('Payment consumer error', err);
    throw err;
  }
}

module.exports = { run };
