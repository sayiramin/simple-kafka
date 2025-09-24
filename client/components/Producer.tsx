import { useState } from 'react';
import { produceMessage } from '../lib/api';

/**
 * PRODUCER COMPONENT
 * 
 * This component demonstrates how a Kafka producer works:
 * 1. User selects or creates a topic
 * 2. User enters message data
 * 3. Message is sent to the broker
 * 4. Broker assigns an offset and stores the message
 */

interface ProducerProps {
  onMessageSent?: (topic: string, message: any) => void;
}

export default function Producer({ onMessageSent }: ProducerProps) {
  const [topic, setTopic] = useState('');
  const [messageData, setMessageData] = useState('');
  const [isLoading, setIsLoading] = useState(false);
  const [lastResult, setLastResult] = useState<any>(null);

  /**
   * STEP-BY-STEP MESSAGE PRODUCTION
   * 
   * This function shows what happens when a producer sends a message:
   */
  const handleSendMessage = async (e: React.FormEvent) => {
    e.preventDefault();
    
    if (!topic.trim() || !messageData.trim()) {
      alert('Please enter both topic and message data');
      return;
    }

    setIsLoading(true);
    setLastResult(null);

    try {
      console.log('\n=== PRODUCER WORKFLOW ===');
      console.log('Step 1: User wants to send message');
      console.log(`  Topic: "${topic}"`);
      console.log(`  Data: "${messageData}"`);

      // Try to parse as JSON, fallback to string
      let parsedData;
      try {
        parsedData = JSON.parse(messageData);
        console.log('Step 2: Data parsed as JSON');
      } catch {
        parsedData = messageData;
        console.log('Step 2: Data treated as string');
      }

      console.log('Step 3: Sending to broker...');
      
      // Send to broker
      const result = await produceMessage(topic, parsedData);
      
      console.log('Step 4: Broker response received');
      console.log(`  Message ID: ${result.message.id}`);
      console.log(`  Assigned Offset: ${result.message.offset}`);
      console.log(`  Timestamp: ${new Date(result.message.timestamp).toLocaleString()}`);
      console.log('=== PRODUCER WORKFLOW COMPLETE ===\n');

      setLastResult(result);
      setMessageData(''); // Clear input
      
      // Notify parent component
      if (onMessageSent) {
        onMessageSent(topic, result.message);
      }

    } catch (error: any) {
      console.error('❌ PRODUCER ERROR:', error);
      alert(`Failed to send message: ${error.response?.data?.error || error.message}`);
    } finally {
      setIsLoading(false);
    }
  };

  return (
    <div className="producer-section">
      <h2>📤 Kafka Producer</h2>
      <div className="explanation">
        <p><strong>What is a Producer?</strong></p>
        <p>A producer sends messages to Kafka topics. Each message gets assigned an offset (position) in the topic.</p>
      </div>

      <form onSubmit={handleSendMessage} className="producer-form">
        <div className="form-group">
          <label htmlFor="topic">Topic Name:</label>
          <input
            id="topic"
            type="text"
            value={topic}
            onChange={(e) => setTopic(e.target.value)}
            placeholder="e.g., user-events, orders, notifications"
            disabled={isLoading}
          />
          <small>Topics are like categories. If it doesn't exist, it will be created.</small>
        </div>

        <div className="form-group">
          <label htmlFor="message">Message Data:</label>
          <textarea
            id="message"
            value={messageData}
            onChange={(e) => setMessageData(e.target.value)}
            placeholder='{"userId": 123, "action": "login"} or just plain text'
            rows={4}
            disabled={isLoading}
          />
          <small>Can be JSON object or plain text. Try: {`{"user": "john", "event": "click"}`}</small>
        </div>

        <button type="submit" disabled={isLoading} className="send-button">
          {isLoading ? '📤 Sending...' : '📤 Send Message'}
        </button>
      </form>

      {/* Show result of last message sent */}
      {lastResult && (
        <div className="result-section">
          <h3>✅ Message Sent Successfully!</h3>
          <div className="result-details">
            <p><strong>Message ID:</strong> {lastResult.message.id}</p>
            <p><strong>Topic:</strong> {lastResult.message.topic}</p>
            <p><strong>Offset:</strong> {lastResult.message.offset}</p>
            <p><strong>Timestamp:</strong> {new Date(lastResult.message.timestamp).toLocaleString()}</p>
          </div>
          <div className="explanation">
            <p><strong>What just happened?</strong></p>
            <ol>
              <li>Your message was sent to the broker</li>
              <li>The broker assigned it offset #{lastResult.message.offset}</li>
              <li>The message is now stored and ready for consumers</li>
              <li>Consumers can read it using this offset</li>
            </ol>
          </div>
        </div>
      )}

      <style jsx>{`
        .producer-section {
          border: 2px solid #4CAF50;
          border-radius: 8px;
          padding: 20px;
          margin: 20px 0;
          background: #f9fff9;
        }
        
        .explanation {
          background: #e8f5e8;
          padding: 15px;
          border-radius: 5px;
          margin: 15px 0;
          border-left: 4px solid #4CAF50;
        }
        
        .producer-form {
          margin: 20px 0;
        }
        
        .form-group {
          margin: 15px 0;
        }
        
        .form-group label {
          display: block;
          font-weight: bold;
          margin-bottom: 5px;
          color: #2E7D32;
        }
        
        .form-group input,
        .form-group textarea {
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
        
        .send-button {
          background: #4CAF50;
          color: white;
          padding: 12px 24px;
          border: none;
          border-radius: 5px;
          cursor: pointer;
          font-size: 16px;
          font-weight: bold;
        }
        
        .send-button:hover:not(:disabled) {
          background: #45a049;
        }
        
        .send-button:disabled {
          background: #ccc;
          cursor: not-allowed;
        }
        
        .result-section {
          background: #e8f5e8;
          border: 2px solid #4CAF50;
          border-radius: 5px;
          padding: 15px;
          margin-top: 20px;
        }
        
        .result-details {
          background: white;
          padding: 10px;
          border-radius: 3px;
          margin: 10px 0;
          font-family: monospace;
        }
        
        .result-details p {
          margin: 5px 0;
        }
        
        h2 {
          color: #2E7D32;
          margin-top: 0;
        }
        
        h3 {
          color: #2E7D32;
          margin-top: 0;
        }
      `}</style>
    </div>
  );
}
