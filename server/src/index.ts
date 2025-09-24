import express from 'express';
import cors from 'cors';
import { createServer } from 'http';
import { WebSocketServer } from 'ws';
import { SimpleBroker } from './broker';

/**
 * KAFKA API SERVER
 * 
 * This Express server exposes our Kafka broker through REST APIs.
 * In real Kafka, this would use a binary protocol, but HTTP is easier to understand.
 */

const app = express();
const server = createServer(app);
const wss = new WebSocketServer({ server });

// Create our broker instance
const broker = new SimpleBroker();

// Middleware
app.use(cors());
app.use(express.json());

// WebSocket for real-time updates
wss.on('connection', (ws) => {
  console.log('🔌 WebSocket client connected');
  
  ws.on('close', () => {
    console.log('🔌 WebSocket client disconnected');
  });
});

// Broadcast new messages to all connected clients
function broadcastMessage(message: any) {
  wss.clients.forEach(client => {
    if (client.readyState === 1) { // WebSocket.OPEN
      client.send(JSON.stringify(message));
    }
  });
}

/**
 * PRODUCER API ENDPOINT
 * 
 * POST /api/produce
 * 
 * This is how producers send messages to topics.
 * Real Kafka producers batch messages for efficiency, but we'll keep it simple.
 */
app.post('/api/produce', (req, res) => {
  try {
    const { topic, data } = req.body;
    
    console.log('\n=== PRODUCER REQUEST ===');
    console.log(`Topic: ${topic}`);
    console.log(`Data:`, data);
    
    // Validate input
    if (!topic || data === undefined) {
      return res.status(400).json({ 
        error: 'Missing required fields: topic and data' 
      });
    }

    // Produce message using our broker
    const message = broker.produce(topic, data);
    
    // Notify WebSocket clients about new message
    broadcastMessage({
      type: 'NEW_MESSAGE',
      message
    });

    console.log('=== PRODUCER RESPONSE ===');
    console.log(`Message ID: ${message.id}`);
    console.log(`Offset: ${message.offset}\n`);

    res.json({
      success: true,
      message: {
        id: message.id,
        topic: message.topic,
        offset: message.offset,
        timestamp: message.timestamp
      }
    });
  } catch (error) {
    console.error('❌ Producer error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

/**
 * CONSUMER API ENDPOINT
 * 
 * GET /api/consume/:topic
 * 
 * This is how consumers read messages from topics.
 * Query parameters:
 * - consumerId: Unique identifier for the consumer
 * - maxMessages: Maximum number of messages to return (default: 10)
 */
app.get('/api/consume/:topic', (req, res) => {
  try {
    const { topic } = req.params;
    const { consumerId, maxMessages } = req.query;
    
    console.log('\n=== CONSUMER REQUEST ===');
    console.log(`Topic: ${topic}`);
    console.log(`Consumer ID: ${consumerId}`);
    console.log(`Max Messages: ${maxMessages || 10}`);

    // Validate input
    if (!consumerId) {
      return res.status(400).json({ 
        error: 'Missing required query parameter: consumerId' 
      });
    }

    // Consume messages using our broker
    const messages = broker.consume(
      topic, 
      consumerId as string, 
      maxMessages ? parseInt(maxMessages as string) : 10
    );

    console.log('=== CONSUMER RESPONSE ===');
    console.log(`Messages returned: ${messages.length}`);
    if (messages.length > 0) {
      console.log(`Offset range: ${messages[0].offset} - ${messages[messages.length - 1].offset}`);
    }
    console.log('');

    res.json({
      success: true,
      messages,
      topic,
      consumerId,
      count: messages.length
    });
  } catch (error) {
    console.error('❌ Consumer error:', error);
    res.status(500).json({ error: 'Internal server error' });
  }
});

/**
 * TOPIC MANAGEMENT ENDPOINTS
 * 
 * These help us inspect and manage topics
 */

// List all topics
app.get('/api/topics', (req, res) => {
  console.log('\n=== TOPICS REQUEST ===');
  
  const topics = broker.getTopics().map(topicName => {
    const info = broker.getTopicInfo(topicName);
    return info;
  });

  console.log(`Topics found: ${topics.length}`);
  console.log('');

  res.json({
    success: true,
    topics
  });
});

// Get specific topic information
app.get('/api/topics/:topic', (req, res) => {
  const { topic } = req.params;
  
  console.log(`\n=== TOPIC INFO REQUEST: ${topic} ===`);
  
  const info = broker.getTopicInfo(topic);
  
  if (!info) {
    console.log(`Topic "${topic}" not found\n`);
    return res.status(404).json({ 
      error: `Topic "${topic}" not found` 
    });
  }

  console.log(`Messages: ${info.messageCount}`);
  console.log(`Consumers: ${info.consumers.length}\n`);

  res.json({
    success: true,
    topic: info
  });
});

// Get all messages in a topic (for debugging)
app.get('/api/topics/:topic/messages', (req, res) => {
  const { topic } = req.params;
  
  const messages = broker.getAllMessages(topic);
  
  res.json({
    success: true,
    topic,
    messages,
    count: messages.length
  });
});

/**
 * HEALTH CHECK
 */
app.get('/api/health', (req, res) => {
  res.json({ 
    status: 'healthy', 
    timestamp: new Date().toISOString(),
    topics: broker.getTopics().length
  });
});

// Start server
const PORT = process.env.PORT || 3001;

server.listen(PORT, () => {
  console.log('🚀 Simple Kafka Server Started');
  console.log('================================');
  console.log(`📡 HTTP Server: http://localhost:${PORT}`);
  console.log(`🔌 WebSocket Server: ws://localhost:${PORT}`);
  console.log('');
  console.log('📋 Available Endpoints:');
  console.log('  POST /api/produce          - Send messages');
  console.log('  GET  /api/consume/:topic   - Read messages');
  console.log('  GET  /api/topics           - List topics');
  console.log('  GET  /api/topics/:topic    - Topic info');
  console.log('  GET  /api/health           - Health check');
  console.log('');
  console.log('🎯 Ready to simulate Kafka operations!');
  console.log('================================\n');
});
