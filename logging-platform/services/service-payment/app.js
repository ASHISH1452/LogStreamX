const express = require("express");
const fs = require("fs");
const app = express();

// generate structured JSON logs every 2 seconds
setInterval(() => {

  const logLine = JSON.stringify({
    service: "payment",
    level: "info",
    log: "Payment processed successfully",
    timestamp: Date.now(),
    subject: "logs.stream"   // REQUIRED for NATS JetStream
  });

  console.log(logLine);

  // macOS: log file for FluentBit tail input
  fs.appendFileSync("/fluentbit-data/payment.log", logLine + "\n");

}, 2000);

app.get("/", (req, res) => {
  res.json({ service: "payment", status: "running" });
});

app.listen(5000, () => {
  console.log("payment service running on port 5000");
});

