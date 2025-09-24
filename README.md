# Simple Kafka - Learn Kafka Concepts Through Implementation

This project implements a simplified version of Apache Kafka to help you understand core messaging concepts through hands-on experience.

## 🎯 What You'll Learn

### Core Kafka Concepts Demonstrated:

1. **Topics** - Categories where messages are stored
2. **Producers** - Applications that send messages
3. **Consumers** - Applications that read messages
4. **Offsets** - Sequential positions of messages
5. **Brokers** - Servers that store and manage messages
6. **Consumer Groups** - Multiple consumers working together (simplified)

## 🏗️ Architecture Overview

```
┌─────────────────┐    HTTP/WebSocket    ┌─────────────────┐
│   React Client  │ ◄─────────────────► │  Express Server │
│                 │                      │   (Kafka Broker)│
│ • Producer UI   │                      │                 │
│ • Consumer UI   │                      │ • Topic Storage │
│ • Dashboard     │                      │ • Offset Mgmt   │
│ • Real-time     │                      │ • Message Queue │
└─────────────────┘                      └─────────────────┘
```

## 🚀 Quick Start

### Prerequisites
- Node.js 18+ 
- npm or yarn

### Installation & Setup

1. **Clone and Install Dependencies**
   ```bash
   cd simple-kafka
   npm run setup
   ```

2. **Start the System**
   ```bash
   npm run dev
   ```

   This starts:
   - Backend server on http://localhost:3001
   - Frontend client on http://localhost:3000

3. **Open Your Browser**
   - Navigate to http://localhost:3000
   - You'll see the complete Kafka learning interface

## 📚 Step-by-Step Learning Guide

### Step 1: Understanding the Producer 📤

**What happens when you send a message:**

1. **User Action**: Enter a topic name and message data
2. **Client Request**: Frontend sends HTTP POST to `/api/produce`
3. **Broker Processing**:
   - Creates topic if it doesn't exist
   - Assigns sequential offset to message
   - Stores message in memory
   - Returns confirmation with offset
4. **Real-time Notification**: WebSocket broadcasts new message to all clients

**Try This:**
```javascript
// Example message to send
Topic: "user-events"
Data: {"userId": 123, "action": "login", "timestamp": "2024-01-15T10:30:00Z"}
```

**Key Learning Points:**
- Each message gets a unique, sequential offset
- Topics are created automatically when first used
- Producers don't know who will consume their messages
- Messages are immutable once stored

### Step 2: Understanding the Consumer 📥

**What happens when you consume messages:**

1. **Consumer Registration**: System tracks each consumer by unique ID
2. **Offset Tracking**: Broker remembers where each consumer last read
3. **Message Retrieval**: Consumer gets only new messages since last position
4. **Position Update**: Consumer's offset is updated after successful read

**Try This:**
1. Send some messages using the Producer
2. Create a consumer with ID "consumer-1"
3. Consume messages from the same topic
4. Send more messages
5. Consume again - you'll only get the new messages!

**Key Learning Points:**
- Each consumer maintains its own reading position (offset)
- Multiple consumers can read the same messages independently
- Consumers only get messages published after their last read position
- Consumer state persists across sessions (in our simple implementation)

### Step 3: Understanding Offsets 🔢

**Offset Mechanics:**

```
Topic: "orders"
Offset 0: {"orderId": 1, "amount": 100}
Offset 1: {"orderId": 2, "amount": 250}
Offset 2: {"orderId": 3, "amount": 75}
         ↑
    Next message will get offset 3
```

**Consumer Tracking:**
```
Consumer "order-processor": Last read offset 1
Consumer "analytics":       Last read offset 2
Consumer "audit-log":       Last read offset 0
```

**Try This Experiment:**
1. Send 5 messages to topic "test"
2. Create consumer "A" and consume all messages
3. Send 3 more messages
4. Create consumer "B" and consume - it gets all 8 messages
5. Consumer "A" consumes again - it gets only the 3 new messages

### Step 4: Understanding the Dashboard 📊

**System Monitoring:**

The dashboard shows:
- **Topics**: All created topics and their message counts
- **Consumers**: Active consumers and their current positions
- **Consumer Lag**: How many messages each consumer is behind
- **Real-time Stats**: Live updates as messages flow through the system

**Key Metrics Explained:**
- **Message Count**: Total messages ever sent to this topic
- **Next Offset**: The offset that will be assigned to the next message
- **Consumer Position**: The last offset each consumer has read
- **Consumer Lag**: `(Next Offset - 1) - Consumer Position`

## 🔍 Deep Dive: How It Works

### Backend Architecture (`/server`)

#### 1. Message Storage (`broker.ts`)
```typescript
// Simplified Kafka broker implementation
class SimpleBroker {
  private topics: Map<string, Topic> = new Map();
  private consumers: Map<string, ConsumerState> = new Map();
  
  // Producer workflow
  produce(topicName: string, data: any): Message {
    // 1. Get or create topic
    // 2. Assign offset
    // 3. Store message
    // 4. Return confirmation
  }
  
  // Consumer workflow  
  consume(topicName: string, consumerId: string): Message[] {
    // 1. Check consumer's last position
    // 2. Get new messages since that position
    // 3. Update consumer's position
    // 4. Return messages
  }
}
```

#### 2. API Endpoints (`index.ts`)
- `POST /api/produce` - Send messages to topics
- `GET /api/consume/:topic` - Read messages from topics
- `GET /api/topics` - List all topics and their stats
- `GET /api/topics/:topic` - Get detailed topic information
- WebSocket connection for real-time updates

### Frontend Architecture (`/client`)

#### 1. Producer Component (`Producer.tsx`)
- Form for entering topic and message data
- Handles message sending with error handling
- Shows confirmation with assigned offset
- Explains what happened step-by-step

#### 2. Consumer Component (`Consumer.tsx`)
- Interface for consuming messages from topics
- Tracks consumer ID and reading position
- Auto-consume mode for real-time message processing
- Visual display of consumed messages with offsets

#### 3. Dashboard Component (`Dashboard.tsx`)
- System overview with key metrics
- Topic listing with message counts
- Consumer tracking and lag monitoring
- Real-time updates every 5 seconds

## 🧪 Experiments to Try

### Experiment 1: Multiple Consumers
1. Send 10 messages to topic "experiment"
2. Create consumer "reader-1" and consume all messages
3. Create consumer "reader-2" and consume - it gets all 10 messages too!
4. Send 5 more messages
5. Both consumers consume again - each gets only the 5 new messages

**Learning**: Each consumer maintains independent reading positions

### Experiment 2: Consumer Lag
1. Send 20 messages to topic "backlog"
2. Create consumer "slow-processor" and consume only 5 messages
3. Check dashboard - you'll see the consumer is 15 messages behind
4. Send 10 more messages
5. Dashboard shows consumer is now 25 messages behind

**Learning**: Consumer lag shows how far behind a consumer is

### Experiment 3: Topic Partitioning (Conceptual)
While our implementation uses single partitions, real Kafka partitions topics:
1. Send messages with different keys (user IDs)
2. Imagine these would go to different partitions
3. Multiple consumers could process different partitions in parallel

**Learning**: Partitioning enables parallel processing and scalability

## 🔄 Real Kafka vs. Our Implementation

### What's the Same:
- ✅ Topics store messages
- ✅ Producers send, consumers receive
- ✅ Offsets track message positions
- ✅ Consumer groups (simplified)
- ✅ Broker manages everything

### What's Different:

| Feature | Our Implementation | Real Kafka |
|---------|-------------------|------------|
| **Storage** | In-memory | Persistent disk storage |
| **Protocol** | HTTP/WebSocket | Binary TCP protocol |
| **Partitioning** | Single partition | Multiple partitions per topic |
| **Replication** | None | Multi-replica for fault tolerance |
| **Scalability** | Single server | Distributed cluster |
| **Durability** | Lost on restart | Configurable retention |
| **Performance** | Demo-level | Production-grade |

### Real Kafka Features Not Implemented:
- **Partitioning**: Topics split across multiple partitions
- **Replication**: Data copied across multiple brokers
- **Consumer Groups**: Automatic partition assignment
- **Transactions**: ACID guarantees
- **Schema Registry**: Message format management
- **Stream Processing**: Real-time data transformation
- **Compaction**: Log cleanup strategies
- **Security**: Authentication, authorization, encryption

## 🎓 Next Steps

After understanding these concepts:

1. **Learn Real Kafka**: Install Apache Kafka and try the same operations
2. **Explore Kafka Streams**: Real-time stream processing
3. **Study Consumer Groups**: How multiple consumers coordinate
4. **Understand Partitioning**: How Kafka scales horizontally
5. **Learn About Replication**: How Kafka ensures reliability

## 🛠️ Technical Implementation Notes

### Message Flow
```
Producer → HTTP POST → Broker → In-Memory Storage → WebSocket Broadcast
                                   ↓
Consumer ← HTTP GET ← Offset Tracking ← Message Retrieval
```

### Data Structures
```typescript
interface Message {
  id: string;        // Unique identifier
  topic: string;     // Topic name
  data: any;         // Message payload
  timestamp: number; // Creation time
  offset: number;    // Position in topic
}

interface Topic {
  name: string;         // Topic name
  messages: Message[];  // All messages
  nextOffset: number;   // Next available offset
}

interface ConsumerState {
  consumerId: string;  // Consumer identifier
  topic: string;       // Subscribed topic
  lastOffset: number;  // Last read position
}
```

### Error Handling
- Invalid topic names
- Missing consumer IDs
- Network failures
- Malformed message data

## 🤝 Contributing

This is an educational project. Feel free to:
- Add more Kafka features
- Improve the UI/UX
- Add more detailed explanations
- Create additional learning exercises

## 📄 License

MIT License - Feel free to use this for learning and teaching Kafka concepts!

---

**Happy Learning! 🚀**

Remember: This is a simplified implementation for learning. Real Kafka is much more sophisticated and handles production-scale distributed messaging with high throughput, fault tolerance, and advanced features.
