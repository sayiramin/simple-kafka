import { Message, Topic, ConsumerState } from './types';

/**
 * SIMPLE KAFKA BROKER
 * 
 * This is the core of our Kafka-like system. In real Kafka, this would be
 * distributed across multiple servers, but we'll simulate it in memory.
 * 
 * Key responsibilities:
 * 1. Store messages in topics
 * 2. Handle producer requests (publishing messages)
 * 3. Handle consumer requests (reading messages)
 * 4. Track consumer offsets
 */
export class SimpleBroker {
  // STEP 1: Storage - In-memory storage for topics and consumer states
  private topics: Map<string, Topic> = new Map();
  private consumers: Map<string, ConsumerState> = new Map();

  /**
   * PRODUCER FUNCTIONALITY
   * 
   * When a producer wants to send a message, this is what happens:
   * 1. Check if topic exists, create if not
   * 2. Assign an offset (sequential number)
   * 3. Store the message
   * 4. Return confirmation
   */
  produce(topicName: string, data: any): Message {
    console.log(`📤 PRODUCER: Publishing message to topic "${topicName}"`);
    
    // Step 1: Get or create topic
    let topic = this.topics.get(topicName);
    if (!topic) {
      console.log(`📝 BROKER: Creating new topic "${topicName}"`);
      topic = {
        name: topicName,
        messages: [],
        nextOffset: 0
      };
      this.topics.set(topicName, topic);
    }

    // Step 2: Create message with offset
    const message: Message = {
      id: `msg-${Date.now()}-${Math.random().toString(36).substr(2, 9)}`,
      topic: topicName,
      data,
      timestamp: Date.now(),
      offset: topic.nextOffset
    };

    // Step 3: Store message and increment offset
    topic.messages.push(message);
    topic.nextOffset++;

    console.log(`✅ BROKER: Message stored at offset ${message.offset}`);
    return message;
  }

  /**
   * CONSUMER FUNCTIONALITY
   * 
   * When a consumer wants to read messages:
   * 1. Check consumer's last read position (offset)
   * 2. Return all new messages since that position
   * 3. Update consumer's position
   */
  consume(topicName: string, consumerId: string, maxMessages: number = 10): Message[] {
    console.log(`📥 CONSUMER: "${consumerId}" requesting messages from "${topicName}"`);
    
    // Step 1: Check if topic exists
    const topic = this.topics.get(topicName);
    if (!topic) {
      console.log(`❌ BROKER: Topic "${topicName}" does not exist`);
      return [];
    }

    // Step 2: Get consumer's current position
    const consumerKey = `${consumerId}-${topicName}`;
    let consumer = this.consumers.get(consumerKey);
    
    if (!consumer) {
      // New consumer starts from the beginning
      console.log(`👤 BROKER: New consumer "${consumerId}" starting from offset 0`);
      consumer = {
        consumerId,
        topic: topicName,
        lastOffset: -1  // -1 means start from beginning
      };
      this.consumers.set(consumerKey, consumer);
    }

    // Step 3: Get new messages since last offset
    const startOffset = consumer.lastOffset + 1;
    const newMessages = topic.messages
      .filter(msg => msg.offset >= startOffset)
      .slice(0, maxMessages);

    // Step 4: Update consumer's position
    if (newMessages.length > 0) {
      consumer.lastOffset = newMessages[newMessages.length - 1].offset;
      console.log(`📍 BROKER: Consumer "${consumerId}" position updated to offset ${consumer.lastOffset}`);
    }

    console.log(`📦 BROKER: Returning ${newMessages.length} messages to consumer`);
    return newMessages;
  }

  /**
   * UTILITY FUNCTIONS
   * 
   * These help us inspect the broker state
   */
  getTopics(): string[] {
    return Array.from(this.topics.keys());
  }

  getTopicInfo(topicName: string) {
    const topic = this.topics.get(topicName);
    if (!topic) return null;

    return {
      name: topic.name,
      messageCount: topic.messages.length,
      nextOffset: topic.nextOffset,
      consumers: Array.from(this.consumers.values())
        .filter(c => c.topic === topicName)
        .map(c => ({
          id: c.consumerId,
          lastOffset: c.lastOffset
        }))
    };
  }

  // Get all messages in a topic (for debugging)
  getAllMessages(topicName: string): Message[] {
    const topic = this.topics.get(topicName);
    return topic ? topic.messages : [];
  }
}
