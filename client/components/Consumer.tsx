import { useState, useEffect } from 'react';
import { consumeMessages } from '../lib/api';

/**
 * CONSUMER COMPONENT
 * 
 * This component demonstrates how a Kafka consumer works:
 * 1. Consumer subscribes to a topic with a unique ID
 * 2. Broker tracks where this consumer left off (offset)
 * 3. Consumer gets only new messages since last read
 * 4. Consumer's position is automatically updated
 */

interface Message {
  id: string;
  topic: string;
  data: any;
  timestamp: number;
  offset: number;
}

interface ConsumerProps {
  newMessage?: Message | null;
}

export default function Consumer({ newMessage }: ConsumerProps) {
  const [topic, setTopic] = useState('');
  const [consumerId, setConsumerId] = useState('');
  const [messages, setMessages] = useState<Message[]>([]);
  const [isConsuming, setIsConsuming] = useState(false);
  const [autoConsume, setAutoConsume] = useState(false);
  const [lastConsumeResult, setLastConsumeResult] = useState<any>(null);

  // Generate a random consumer ID on component mount
  useEffect(() => {
    const randomId = `consumer-${Math.random().toString(36).substr(2, 8)}`;
    setConsumerId(randomId);
  }, []);

  // Auto-consume when enabled
  useEffect(() => {
    if (!autoConsume || !topic.trim()) return;

    const interval = setInterval(() => {
      handleConsume(false); // Silent consume
    }, 2000);

    return () => clearInterval(interval);
  }, [autoConsume, topic]);

  // React to new messages from WebSocket
  useEffect(() => {
    if (newMessage && autoConsume && newMessage.topic === topic) {
      console.log('🔔 New message notification received, auto-consuming...');
      setTimeout(() => handleConsume(false), 500); // Small delay to ensure message is stored
    }
  }, [newMessage, autoConsume, topic]);

  /**
   * STEP-BY-STEP MESSAGE CONSUMPTION
   * 
   * This function shows what happens when a consumer reads messages:
   */
  const handleConsume = async (showLogs = true) => {
    if (!topic.trim()) {
      alert('Please enter a topic name');
      return;
    }

    setIsConsuming(true);

    try {
      if (showLogs) {
        console.log('\n=== CONSUMER WORKFLOW ===');
        console.log('Step 1: Consumer requests messages');
        console.log(`  Topic: "${topic}"`);
        console.log(`  Consumer ID: "${consumerId}"`);
        console.log('Step 2: Broker checks consumer\'s last position (offset)');
      }

      // Request messages from broker
      const result = await consumeMessages(topic, consumerId, 10);

      if (showLogs) {
        console.log('Step 3: Broker returns new messages since last offset');
        console.log(`  Messages received: ${result.messages.length}`);
        
        if (result.messages.length > 0) {
          const firstOffset = result.messages[0].offset;
          const lastOffset = result.messages[result.messages.length - 1].offset;
          console.log(`  Offset range: ${firstOffset} - ${lastOffset}`);
          console.log('Step 4: Consumer position updated to latest offset');
        } else {
          console.log('  No new messages available');
        }
        console.log('=== CONSUMER WORKFLOW COMPLETE ===\n');
      }

      // Add new messages to our display
      if (result.messages.length > 0) {
        setMessages(prev => [...prev, ...result.messages]);
      }
      
      setLastConsumeResult(result);

    } catch (error: any) {
      console.error('❌ CONSUMER ERROR:', error);
      if (showLogs) {
        alert(`Failed to consume messages: ${error.response?.data?.error || error.message}`);
      }
    } finally {
      setIsConsuming(false);
    }
  };

  const clearMessages = () => {
    setMessages([]);
    setLastConsumeResult(null);
  };

  return (
    <div className="consumer-section">
      <h2>📥 Kafka Consumer</h2>
      <div className="explanation">
        <p><strong>What is a Consumer?</strong></p>
        <p>A consumer reads messages from topics. Kafka remembers where each consumer left off using "offsets".</p>
      </div>

      <div className="consumer-controls">
        <div className="form-group">
          <label htmlFor="consumer-topic">Topic to Consume From:</label>
          <input
            id="consumer-topic"
            type="text"
            value={topic}
            onChange={(e) => setTopic(e.target.value)}
            placeholder="Enter topic name"
            disabled={isConsuming}
          />
        </div>

        <div className="form-group">
          <label htmlFor="consumer-id">Consumer ID:</label>
          <input
            id="consumer-id"
            type="text"
            value={consumerId}
            onChange={(e) => setConsumerId(e.target.value)}
            placeholder="Unique consumer identifier"
            disabled={isConsuming}
          />
          <small>Each consumer needs a unique ID. Kafka tracks reading position per consumer.</small>
        </div>

        <div className="button-group">
          <button 
            onClick={() => handleConsume(true)} 
            disabled={isConsuming || !topic.trim()}
            className="consume-button"
          >
            {isConsuming ? '📥 Consuming...' : '📥 Consume Messages'}
          </button>

          <label className="auto-consume-label">
            <input
              type="checkbox"
              checked={autoConsume}
              onChange={(e) => setAutoConsume(e.target.checked)}
              disabled={!topic.trim()}
            />
            Auto-consume (every 2s)
          </label>

          <button onClick={clearMessages} className="clear-button">
            🗑️ Clear
          </button>
        </div>
      </div>

      {/* Show last consume result */}
      {lastConsumeResult && (
        <div className="consume-result">
          <h3>📊 Last Consume Result</h3>
          <p><strong>Messages fetched:</strong> {lastConsumeResult.count}</p>
          <p><strong>Topic:</strong> {lastConsumeResult.topic}</p>
          <p><strong>Consumer:</strong> {lastConsumeResult.consumerId}</p>
        </div>
      )}

      {/* Display consumed messages */}
      <div className="messages-section">
        <h3>📨 Consumed Messages ({messages.length})</h3>
        
        {messages.length === 0 ? (
          <div className="no-messages">
            <p>No messages consumed yet.</p>
            <p>Try producing some messages first, then consume them!</p>
          </div>
        ) : (
          <div className="messages-list">
            {messages.map((message) => (
              <div key={message.id} className="message-item">
                <div className="message-header">
                  <span className="offset">Offset: {message.offset}</span>
                  <span className="timestamp">
                    {new Date(message.timestamp).toLocaleString()}
                  </span>
                </div>
                <div className="message-data">
                  <strong>Data:</strong>
                  <pre>{JSON.stringify(message.data, null, 2)}</pre>
                </div>
                <div className="message-meta">
                  <small>ID: {message.id}</small>
                </div>
              </div>
            ))}
          </div>
        )}
      </div>

      {messages.length > 0 && (
        <div className="explanation">
          <p><strong>Understanding Offsets:</strong></p>
          <p>Each message has an offset (position number). When you consume again with the same Consumer ID, 
             you'll only get messages with higher offsets than what you've already read.</p>
        </div>
      )}

      <style jsx>{`
        .consumer-section {
          border: 2px solid #2196F3;
          border-radius: 8px;
          padding: 20px;
          margin: 20px 0;
          background: #f9f9ff;
        }
        
        .explanation {
          background: #e3f2fd;
          padding: 15px;
          border-radius: 5px;
          margin: 15px 0;
          border-left: 4px solid #2196F3;
        }
        
        .consumer-controls {
          margin: 20px 0;
        }
        
        .form-group {
          margin: 15px 0;
        }
        
        .form-group label {
          display: block;
          font-weight: bold;
          margin-bottom: 5px;
          color: #1976D2;
        }
        
        .form-group input {
          width: 100%;
          padding: 10px;
          border: 2px solid #ddd;
          border-radius: 4px;
          font-family: monospace;
        }
        
        .form-group small {
          display: block;
          color: #666;
          margin-top: 5px;
          font-style: italic;
        }
        
        .button-group {
          display: flex;
          gap: 15px;
          align-items: center;
          flex-wrap: wrap;
        }
        
        .consume-button {
          background: #2196F3;
          color: white;
          padding: 12px 24px;
          border: none;
          border-radius: 5px;
          cursor: pointer;
          font-size: 16px;
          font-weight: bold;
        }
        
        .consume-button:hover:not(:disabled) {
          background: #1976D2;
        }
        
        .consume-button:disabled {
          background: #ccc;
          cursor: not-allowed;
        }
        
        .clear-button {
          background: #f44336;
          color: white;
          padding: 8px 16px;
          border: none;
          border-radius: 5px;
          cursor: pointer;
        }
        
        .auto-consume-label {
          display: flex;
          align-items: center;
          gap: 5px;
          cursor: pointer;
        }
        
        .consume-result {
          background: #e3f2fd;
          border: 2px solid #2196F3;
          border-radius: 5px;
          padding: 15px;
          margin: 15px 0;
        }
        
        .messages-section {
          margin-top: 20px;
        }
        
        .no-messages {
          text-align: center;
          color: #666;
          padding: 20px;
          background: #f5f5f5;
          border-radius: 5px;
        }
        
        .messages-list {
          max-height: 400px;
          overflow-y: auto;
          border: 1px solid #ddd;
          border-radius: 5px;
        }
        
        .message-item {
          border-bottom: 1px solid #eee;
          padding: 15px;
          background: white;
        }
        
        .message-item:last-child {
          border-bottom: none;
        }
        
        .message-header {
          display: flex;
          justify-content: space-between;
          margin-bottom: 10px;
          font-size: 14px;
        }
        
        .offset {
          background: #2196F3;
          color: white;
          padding: 2px 8px;
          border-radius: 3px;
          font-weight: bold;
        }
        
        .timestamp {
          color: #666;
        }
        
        .message-data {
          margin: 10px 0;
        }
        
        .message-data pre {
          background: #f5f5f5;
          padding: 10px;
          border-radius: 3px;
          overflow-x: auto;
          margin: 5px 0;
        }
        
        .message-meta {
          color: #999;
          font-size: 12px;
        }
        
        h2 {
          color: #1976D2;
          margin-top: 0;
        }
        
        h3 {
          color: #1976D2;
        }
      `}</style>
    </div>
  );
}
