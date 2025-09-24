import { useState, useEffect } from 'react';
import Head from 'next/head';
import Producer from '../components/Producer';
import Consumer from '../components/Consumer';
import Dashboard from '../components/Dashboard';
import { createWebSocketConnection } from '../lib/api';

/**
 * MAIN KAFKA LEARNING APPLICATION
 * 
 * This page demonstrates the complete Kafka workflow:
 * 1. Producer sends messages to topics
 * 2. Messages are stored with offsets
 * 3. Consumers read messages from their last position
 * 4. Dashboard shows system overview
 * 5. Real-time updates via WebSocket
 */

interface Message {
  id: string;
  topic: string;
  data: any;
  timestamp: number;
  offset: number;
}

export default function Home() {
  const [newMessage, setNewMessage] = useState<Message | null>(null);
  const [wsConnected, setWsConnected] = useState(false);

  /**
   * WEBSOCKET CONNECTION FOR REAL-TIME UPDATES
   * 
   * This demonstrates how Kafka clients can get real-time notifications
   * when new messages arrive in topics they're interested in.
   */
  useEffect(() => {
    console.log('🔌 Setting up WebSocket connection for real-time updates...');
    
    const ws = createWebSocketConnection((data) => {
      if (data.type === 'NEW_MESSAGE') {
        console.log('🔔 Real-time notification: New message arrived!');
        setNewMessage(data.message);
        
        // Clear the notification after a few seconds
        setTimeout(() => setNewMessage(null), 5000);
      }
    });

    ws.onopen = () => setWsConnected(true);
    ws.onclose = () => setWsConnected(false);

    return () => {
      console.log('🔌 Closing WebSocket connection...');
      ws.close();
    };
  }, []);

  const handleMessageSent = (topic: string, message: any) => {
    console.log(`✅ Message sent to topic "${topic}":`, message);
    // The WebSocket will notify us about this message
  };

  return (
    <>
      <Head>
        <title>Simple Kafka - Learn Kafka Concepts</title>
        <meta name="description" content="Learn Kafka concepts through a simple implementation" />
        <meta name="viewport" content="width=device-width, initial-scale=1" />
      </Head>

      <div className="container">
        {/* Header */}
        <header className="header">
          <h1>🚀 Simple Kafka Learning System</h1>
          <div className="subtitle">
            <p>Learn Apache Kafka concepts through hands-on experience</p>
            <div className="connection-status">
              <span className={`status-indicator ${wsConnected ? 'connected' : 'disconnected'}`}>
                {wsConnected ? '🟢 Real-time Connected' : '🔴 Real-time Disconnected'}
              </span>
            </div>
          </div>
        </header>

        {/* Learning Guide */}
        <section className="learning-guide">
          <h2>📚 How to Use This System</h2>
          <div className="steps">
            <div className="step">
              <div className="step-number">1</div>
              <div className="step-content">
                <h3>📤 Produce Messages</h3>
                <p>Use the Producer to send messages to topics. Each message gets an offset (position number).</p>
              </div>
            </div>
            <div className="step">
              <div className="step-number">2</div>
              <div className="step-content">
                <h3>📥 Consume Messages</h3>
                <p>Use the Consumer to read messages. Kafka remembers where each consumer left off.</p>
              </div>
            </div>
            <div className="step">
              <div className="step-number">3</div>
              <div className="step-content">
                <h3>📊 Monitor System</h3>
                <p>Check the Dashboard to see topics, message counts, and consumer positions.</p>
              </div>
            </div>
          </div>
        </section>

        {/* Real-time notification */}
        {newMessage && (
          <div className="notification">
            <h3>🔔 New Message Alert!</h3>
            <p>A new message was just published to topic <strong>{newMessage.topic}</strong></p>
            <p>Offset: {newMessage.offset} | Time: {new Date(newMessage.timestamp).toLocaleTimeString()}</p>
          </div>
        )}

        {/* Main Components */}
        <main className="main-content">
          {/* Producer Section */}
          <Producer onMessageSent={handleMessageSent} />

          {/* Consumer Section */}
          <Consumer newMessage={newMessage} />

          {/* Dashboard Section */}
          <Dashboard />
        </main>

        {/* Footer with Kafka Concepts */}
        <footer className="footer">
          <div className="concepts-section">
            <h2>🧠 Key Kafka Concepts Demonstrated</h2>
            <div className="concepts-grid">
              <div className="concept">
                <h3>📋 Topics</h3>
                <p>Categories or feeds where messages are published. Like channels in a chat system.</p>
              </div>
              <div className="concept">
                <h3>📤 Producers</h3>
                <p>Applications that send messages to topics. They don't know who will read them.</p>
              </div>
              <div className="concept">
                <h3>📥 Consumers</h3>
                <p>Applications that read messages from topics. Each tracks its own reading position.</p>
              </div>
              <div className="concept">
                <h3>🔢 Offsets</h3>
                <p>Sequential numbers assigned to messages. Like page numbers in a book.</p>
              </div>
              <div className="concept">
                <h3>🏪 Broker</h3>
                <p>The server that stores messages and handles producer/consumer requests.</p>
              </div>
              <div className="concept">
                <h3>👥 Consumer Groups</h3>
                <p>Multiple consumers working together (simplified in our demo).</p>
              </div>
            </div>
          </div>

          <div className="real-kafka-note">
            <h3>🌟 In Real Kafka</h3>
            <ul>
              <li>Messages are persisted to disk for durability</li>
              <li>Topics are partitioned across multiple servers</li>
              <li>Consumer groups allow parallel processing</li>
              <li>Replication ensures high availability</li>
              <li>Binary protocol is used instead of HTTP</li>
              <li>Advanced features like transactions, schemas, and stream processing</li>
            </ul>
          </div>
        </footer>
      </div>

      <style jsx>{`
        .container {
          max-width: 1200px;
          margin: 0 auto;
          padding: 20px;
          font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
        }
        
        .header {
          text-align: center;
          margin-bottom: 40px;
          padding: 40px 20px;
          background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
          color: white;
          border-radius: 15px;
        }
        
        .header h1 {
          margin: 0 0 15px 0;
          font-size: 2.5em;
        }
        
        .subtitle {
          display: flex;
          flex-direction: column;
          align-items: center;
          gap: 15px;
        }
        
        .subtitle p {
          margin: 0;
          font-size: 1.2em;
          opacity: 0.9;
        }
        
        .connection-status {
          background: rgba(255, 255, 255, 0.2);
          padding: 8px 16px;
          border-radius: 20px;
          font-size: 14px;
        }
        
        .status-indicator.connected {
          color: #4CAF50;
        }
        
        .status-indicator.disconnected {
          color: #f44336;
        }
        
        .learning-guide {
          background: #f8f9fa;
          padding: 30px;
          border-radius: 15px;
          margin-bottom: 30px;
          border: 2px solid #e9ecef;
        }
        
        .learning-guide h2 {
          text-align: center;
          color: #495057;
          margin-bottom: 30px;
        }
        
        .steps {
          display: grid;
          grid-template-columns: repeat(auto-fit, minmax(300px, 1fr));
          gap: 25px;
        }
        
        .step {
          display: flex;
          align-items: flex-start;
          gap: 15px;
          background: white;
          padding: 20px;
          border-radius: 10px;
          border: 2px solid #dee2e6;
        }
        
        .step-number {
          background: #007bff;
          color: white;
          width: 40px;
          height: 40px;
          border-radius: 50%;
          display: flex;
          align-items: center;
          justify-content: center;
          font-weight: bold;
          font-size: 18px;
          flex-shrink: 0;
        }
        
        .step-content h3 {
          margin: 0 0 10px 0;
          color: #495057;
        }
        
        .step-content p {
          margin: 0;
          color: #6c757d;
          line-height: 1.5;
        }
        
        .notification {
          background: #d4edda;
          border: 2px solid #c3e6cb;
          border-radius: 10px;
          padding: 20px;
          margin: 20px 0;
          animation: slideIn 0.3s ease-out;
        }
        
        @keyframes slideIn {
          from {
            transform: translateY(-20px);
            opacity: 0;
          }
          to {
            transform: translateY(0);
            opacity: 1;
          }
        }
        
        .notification h3 {
          margin: 0 0 10px 0;
          color: #155724;
        }
        
        .notification p {
          margin: 5px 0;
          color: #155724;
        }
        
        .main-content {
          display: flex;
          flex-direction: column;
          gap: 0;
        }
        
        .footer {
          margin-top: 50px;
          padding: 40px 0;
          border-top: 2px solid #e9ecef;
        }
        
        .concepts-section h2 {
          text-align: center;
          color: #495057;
          margin-bottom: 30px;
        }
        
        .concepts-grid {
          display: grid;
          grid-template-columns: repeat(auto-fit, minmax(250px, 1fr));
          gap: 20px;
          margin-bottom: 40px;
        }
        
        .concept {
          background: #f8f9fa;
          padding: 20px;
          border-radius: 10px;
          border: 2px solid #e9ecef;
          text-align: center;
        }
        
        .concept h3 {
          margin: 0 0 15px 0;
          color: #495057;
        }
        
        .concept p {
          margin: 0;
          color: #6c757d;
          line-height: 1.5;
        }
        
        .real-kafka-note {
          background: #fff3cd;
          border: 2px solid #ffeaa7;
          border-radius: 10px;
          padding: 25px;
        }
        
        .real-kafka-note h3 {
          margin: 0 0 15px 0;
          color: #856404;
        }
        
        .real-kafka-note ul {
          margin: 0;
          color: #856404;
          line-height: 1.6;
        }
        
        .real-kafka-note li {
          margin: 8px 0;
        }
        
        @media (max-width: 768px) {
          .container {
            padding: 10px;
          }
          
          .header h1 {
            font-size: 2em;
          }
          
          .subtitle {
            flex-direction: column;
          }
          
          .steps {
            grid-template-columns: 1fr;
          }
          
          .concepts-grid {
            grid-template-columns: 1fr;
          }
        }
      `}</style>
    </>
  );
}
