const { sendOrder } = require('../producers/order.producer');

async function placeOrder(req, res) {
  const order = req.body;
  await sendOrder(order);
  res.json({ message: "Order placed" });
}

module.exports = { placeOrder };
