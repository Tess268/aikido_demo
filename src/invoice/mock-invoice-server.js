const express = require("express");
const bodyParser = require("body-parser");
const axios = require("axios");
const { Kafka, Partitioners } = require("kafkajs");
const net = require('net');

const app = express();
app.use(bodyParser.json());

// In-memory database
let invoices = [];

// Helper to generate invoice numbers
let invoiceCounter = 1;
function generateInvoiceId() {
  return `INV-${new Date().getFullYear()}-${String(invoiceCounter++).padStart(4, "0")}`;
}

// Inspection service
const INSPECTION_SERVICE_URL = process.env.INSPECTION_SERVICE_URL || "http://inspection:8080";

// Allow comma-separated brokers if desired
const brokerEnv = process.env.KAFKA_BOOTSTRAP_SERVERS || "kafka:9093";
const brokers = brokerEnv.split(",").map(b => b.trim()).filter(Boolean);

// Axios with sane timeout
const http = axios.create({
  baseURL: INSPECTION_SERVICE_URL,
  timeout: 3000, // ms
})

// Kafka setup
const kafka = new Kafka({
  clientId: "invoice",
  brokers
});

const producer = kafka.producer({
  createPartitioner: Partitioners.LegacyPartitioner,
});

const admin = kafka.admin();

function waitForTcp(host, port, { retries = 24, intervalMs = 2500 } = {}) {
  return new Promise((resolve, reject) => {
    let attempt = 0;
    const tryOnce = () => {
      attempt++;
      const socket = net.createConnection({ host, port }, () => {
        socket.end();
        resolve();
      });
      socket.on('error', () => {
        if (attempt >= retries) {
          reject(new Error(`TCP ${host}:${port} not open after ${retries} attempts`));
        } else {
          setTimeout(tryOnce, intervalMs);
        }
      });
    };
    tryOnce();
  });
}

async function connectKafkaWithRetry(maxAttempts = 10) {
  let attempt = 0;
  const baseDelay = 500; // ms

  while (attempt < maxAttempts) {
    try {
      attempt++;
      console.log(`[Kafka] Connecting (attempt ${attempt}/${maxAttempts}) to ${brokers.join(", ")}`);
      await producer.connect();
      await admin.connect();
      console.log("[Kafka] Connected");
      return;
    } catch (err) {
      const delay = Math.min(baseDelay * 2 ** (attempt - 1), 5000);
      console.error(`[Kafka] Connect failed: ${err.message}. Retrying in ${delay}ms...`);
      await new Promise(res => setTimeout(res, delay));
    }
  }
  throw new Error("Failed to connect to Kafka after retries");
}

async function ensureTopics() {
  const topics = ["invoice-generated", "invoice-sent"];
  try {
    const existing = await admin.listTopics();
    const toCreate = topics.filter(t => !existing.includes(t));
    if (toCreate.length > 0) {
      console.log(`[Kafka] Creating topics: ${toCreate.join(", ")}`);
      await admin.createTopics({
        topics: toCreate.map(t => ({ topic: t, numPartitions: 1, replicationFactor: 1 })),
        waitForLeaders: true,
      });
    } else {
      console.log("[Kafka] Topics already exist");
    }
  } catch (err) {
    console.error("[Kafka] Failed to ensure topics:", err.message);
    throw err;
  }
}

// Publish events
async function publishInvoiceGenerated(invoice) {
  try {
    await producer.send({
      topic: "invoice-generated",
      messages: [
        { value: JSON.stringify({
          invoiceId: invoice.invoiceId,
          wagonId: invoice.wagonId,
          totalAmount: invoice.totalAmount,
          createdAt: invoice.createdAt
        })}
      ]
    });
    console.log(`Published invoice-generated for ${invoice.invoiceId}`);
  } catch (err) {
    console.error("Failed to publish invoice-generated:", err);
  }
}

async function publishInvoiceSent(invoice) {
  try {
    await producer.send({
      topic: "invoice-sent",
      messages: [
        { value: JSON.stringify({
          invoiceId: invoice.invoiceId,
          recipient: invoice.recipient,
          sentTime: invoice.sentAt
        })}
      ]
    });
    console.log(`Published invoice-sent for ${invoice.invoiceId}`);
  } catch (err) {
    console.error("Failed to publish invoice-sent:", err);
  }
}

// Preload mock data
async function seedDatabase() {
  const wagonIdsToSeed = ["WGN-1001", "WGN-2033"];

  for (const wagonId of wagonIdsToSeed) {
    try {
      const response = await axios.get(`${INSPECTION_SERVICE_URL}/inspection/${wagonId}`);
      const inspectionReport = JSON.parse(JSON.stringify(response.data)); // deep copy

      const invoice = {
        invoiceId: generateInvoiceId(),
        wagonId,
        repairDetails: `Auto-generated invoice for wagon ${wagonId}`,
        inspectionReport,
        totalAmount: Math.floor(Math.random() * 1000) + 500,
        status: wagonId === "WGN-2033" ? "sent" : "generated",
        createdAt: new Date().toISOString(),
        recipient: wagonId === "WGN-2033" ? "customer@example.com" : null,
        sentAt: wagonId === "WGN-2033" ? new Date().toISOString() : null
      };

      invoices.push(invoice);
      console.log(`Seeded invoice for wagon ${wagonId}`);

      await publishInvoiceGenerated(invoice);
      if (invoice.status == "sent"){
        await publishInvoiceSent(invoice);
      }
    } catch (err) {
      console.error(`Failed to fetch inspection report for wagon ${wagonId}:`, err.message);
    }
  }
}

// Create invoice
app.post("/invoices", async (req, res) => {
  const { wagonId, repairDetails, totalAmount } = req.body;

  if (!wagonId || !repairDetails || typeof totalAmount !== "number") {
    return res.status(400).json({ error: "Missing or invalid invoice data" });
  }

try {
    const response = await axios.get(`${INSPECTION_SERVICE_URL}/inspection/${wagonId}`);
    const inspectionReport = JSON.parse(JSON.stringify(response.data)); // deep copy

    const newInvoice = {
      invoiceId: generateInvoiceId(),
      wagonId,
      repairDetails,
      inspectionReport,
      totalAmount,
      status: "generated",
      createdAt: new Date().toISOString(),
      recipient: null,
      sentAt: null
    };

    invoices.push(newInvoice);
    res.status(201).json(newInvoice);

    await publishInvoiceGenerated(newInvoice);
  } catch (err) {
    console.error("Failed to fetch inspection report:", err.message);
    return res.status(400).json({ error: `Inspection report not found for wagon ${wagonId}` });
  }
});

// Get list of invoices
app.get("/invoices", (req, res) => {
  res.json(invoices);
});

// Get one invoice by ID
app.get("/invoices/:invoiceId", (req, res) => {
  const invoice = invoices.find(i => i.invoiceId === req.params.invoiceId);

  if (!invoice) {
    return res.status(404).json({ error: "Invoice not found" });
  }

  res.json(invoice);
});

// Update invoice
app.put("/invoices/:invoiceId", async (req, res) => {
  const invoice = invoices.find(i => i.invoiceId === req.params.invoiceId);

  if (!invoice) {
    return res.status(404).json({ error: "Invoice not found" });
  }

  const allowedFields = ["status", "recipient", "sentAt"];
  const updates = req.body;

  for (const key of Object.keys(updates)) {
    if (!allowedFields.includes(key)) {
      return res.status(400).json({ error: `Invalid field: ${key}` });
    }
  }

  const oldStatus = invoice.status;
  const newStatus = updates.status ?? oldStatus;
  const newRecipient = updates.recipient;

  
  if (oldStatus !== "sent" && newStatus === "sent") {
    const effectiveRecipient = newRecipient ?? invoice.recipient;
    if (!effectiveRecipient || typeof effectiveRecipient !== "string") {
      return res.status(400).json({
        error: "Recipient is required when setting status to 'sent'. Provide a non-empty string in 'recipient'."
      });
    }

    if (!newRecipient) {
      updates.recipient = effectiveRecipient;
    }
  }

  // Apply updates
  Object.assign(invoice, updates);

  // If status changes to 'sent' but no sentAt given -> auto-fill
  if (invoice.status === "sent" && !invoice.sentAt) {
    invoice.sentAt = new Date().toISOString();
  }

  res.json(invoice);

  if (invoice.status == "sent") {
    await publishInvoiceSent(invoice);
  }
});

// Start server
const port = process.env.PORT || 8080;
// app.listen(port, () => {
//   console.log(`Mock Invoice Service running on port ${port}`);
// });

(async () => {
  try {

    await waitForTcp('kafka', 9093, { retries: 30, intervalMs: 2000 } );
    await connectKafkaWithRetry(12);
    await ensureTopics();
    await seedDatabase();

    app.listen(port, () => {
      console.log(`Mock Invoice Service running on port ${port}`);
    });
  } catch (err) {
    console.error("Startup failed:", err);
    process.exit(1);
  }
})();
