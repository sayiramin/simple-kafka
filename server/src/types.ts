/**
 * KAFKA CONCEPT: Message Structure
 * 
 * In Kafka, every message has:
 * - A unique identifier
 * - The topic it belongs to
 * - The actual data payload
 * - A timestamp for ordering
 * - An offset (position in the topic)
 */
export interface Message {
  id: string;           // Unique message identifier
  topic: string;        // Which topic this message belongs to
  data: any;           // The actual message payload
  timestamp: number;    // When the message was created
  offset: number;       // Position in the topic (like an index)
}

/**
 * KAFKA CONCEPT: Topic
 * 
 * A topic is like a category or feed name to which messages are published.
 * In real Kafka, topics are partitioned for scalability, but we'll keep it simple.
 */
export interface Topic {
  name: string;         // Topic name (e.g., "user-events", "orders")
  messages: Message[];  // All messages in this topic
  nextOffset: number;   // Next available offset for new messages
}

/**
 * KAFKA CONCEPT: Consumer State
 * 
 * Consumers need to track where they left off reading messages.
 * This is called the "offset" - it's like a bookmark.
 */
export interface ConsumerState {
  consumerId: string;   // Unique identifier for this consumer
  topic: string;        // Which topic they're consuming from
  lastOffset: number;   // Last message offset they processed
}
