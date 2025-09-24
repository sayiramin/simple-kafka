import { useState, useEffect } from 'react';
import { getTopics, getTopicInfo } from '../lib/api';

/**
 * DASHBOARD COMPONENT
 * 
 * This component provides an overview of the Kafka system:
 * 1. Lists all topics
 * 2. Shows message counts per topic
 * 3. Displays consumer information
 * 4. Provides system health overview
 */

interface TopicInfo {
  name: string;
  messageCount: number;
  nextOffset: number;
  consumers: Array<{
    id: string;
    lastOffset: number;
  }>;
}

export default function Dashboard() {
  const [topics, setTopics] = useState<TopicInfo[]>([]);
  const [isLoading, setIsLoading] = useState(false);
  const [lastRefresh, setLastRefresh] = useState<Date | null>(null);
  const [selectedTopic, setSelectedTopic] = useState<string | null>(null);
  const [topicDetails, setTopicDetails] = useState<TopicInfo | null>(null);

  /**
   * FETCH TOPICS OVERVIEW
   * 
   * This shows all topics in the system and their basic stats
   */
  const fetchTopics = async () => {
    setIsLoading(true);
    try {
      console.log('📊 DASHBOARD: Fetching topics overview...');
      
      const result = await getTopics();
      setTopics(result.topics || []);
      setLastRefresh(new Date());
      
      console.log(`📊 DASHBOARD: Found ${result.topics?.length || 0} topics`);
    } catch (error) {
      console.error('❌ DASHBOARD: Failed to fetch topics:', error);
    } finally {
      setIsLoading(false);
    }
  };

  /**
   * FETCH DETAILED TOPIC INFO
   * 
   * This shows detailed information about a specific topic
   */
  const fetchTopicDetails = async (topicName: string) => {
    try {
      console.log(`📊 DASHBOARD: Fetching details for topic "${topicName}"`);
      
      const result = await getTopicInfo(topicName);
      setTopicDetails(result.topic);
      setSelectedTopic(topicName);
      
      console.log(`📊 DASHBOARD: Topic "${topicName}" has ${result.topic.messageCount} messages`);
    } catch (error) {
      console.error(`❌ DASHBOARD: Failed to fetch topic details:`, error);
    }
  };

  // Auto-refresh every 5 seconds
  useEffect(() => {
    fetchTopics();
    
    const interval = setInterval(fetchTopics, 5000);
    return () => clearInterval(interval);
  }, []);

  const totalMessages = topics.reduce((sum, topic) => sum + topic.messageCount, 0);
  const totalConsumers = topics.reduce((sum, topic) => sum + topic.consumers.length, 0);

  return (
    <div className="dashboard-section">
      <h2>📊 Kafka System Dashboard</h2>
      <div className="explanation">
        <p><strong>What is this Dashboard?</strong></p>
        <p>This shows the current state of our Kafka system - topics, messages, and consumers.</p>
      </div>

      {/* System Overview */}
      <div className="system-overview">
        <h3>🎯 System Overview</h3>
        <div className="stats-grid">
          <div className="stat-card">
            <div className="stat-number">{topics.length}</div>
            <div className="stat-label">Topics</div>
          </div>
          <div className="stat-card">
            <div className="stat-number">{totalMessages}</div>
            <div className="stat-label">Total Messages</div>
          </div>
          <div className="stat-card">
            <div className="stat-number">{totalConsumers}</div>
            <div className="stat-label">Active Consumers</div>
          </div>
        </div>
        
        <div className="refresh-info">
          <button onClick={fetchTopics} disabled={isLoading} className="refresh-button">
            {isLoading ? '🔄 Refreshing...' : '🔄 Refresh'}
          </button>
          {lastRefresh && (
            <span className="last-refresh">
              Last updated: {lastRefresh.toLocaleTimeString()}
            </span>
          )}
        </div>
      </div>

      {/* Topics List */}
      <div className="topics-section">
        <h3>📋 Topics</h3>
        
        {topics.length === 0 ? (
          <div className="no-topics">
            <p>No topics created yet.</p>
            <p>Create your first topic by sending a message with the Producer!</p>
          </div>
        ) : (
          <div className="topics-list">
            {topics.map((topic) => (
              <div 
                key={topic.name} 
                className={`topic-card ${selectedTopic === topic.name ? 'selected' : ''}`}
                onClick={() => fetchTopicDetails(topic.name)}
              >
                <div className="topic-header">
                  <h4>{topic.name}</h4>
                  <span className="message-count">{topic.messageCount} messages</span>
                </div>
                
                <div className="topic-stats">
                  <div className="stat">
                    <span className="stat-label">Next Offset:</span>
                    <span className="stat-value">{topic.nextOffset}</span>
                  </div>
                  <div className="stat">
                    <span className="stat-label">Consumers:</span>
                    <span className="stat-value">{topic.consumers.length}</span>
                  </div>
                </div>

                {topic.consumers.length > 0 && (
                  <div className="consumers-preview">
                    <strong>Consumers:</strong>
                    {topic.consumers.map((consumer) => (
                      <div key={consumer.id} className="consumer-info">
                        <span className="consumer-id">{consumer.id}</span>
                        <span className="consumer-offset">@ offset {consumer.lastOffset}</span>
                      </div>
                    ))}
                  </div>
                )}
              </div>
            ))}
          </div>
        )}
      </div>

      {/* Topic Details */}
      {topicDetails && (
        <div className="topic-details">
          <h3>🔍 Topic Details: {topicDetails.name}</h3>
          
          <div className="details-grid">
            <div className="detail-card">
              <h4>📨 Messages</h4>
              <p><strong>Total:</strong> {topicDetails.messageCount}</p>
              <p><strong>Next Offset:</strong> {topicDetails.nextOffset}</p>
              <div className="explanation">
                <small>
                  Offset {topicDetails.nextOffset - 1} is the latest message. 
                  New messages will get offset {topicDetails.nextOffset}.
                </small>
              </div>
            </div>

            <div className="detail-card">
              <h4>👥 Consumers</h4>
              <p><strong>Active:</strong> {topicDetails.consumers.length}</p>
              
              {topicDetails.consumers.length > 0 ? (
                <div className="consumers-detail">
                  {topicDetails.consumers.map((consumer) => (
                    <div key={consumer.id} className="consumer-detail">
                      <div className="consumer-name">{consumer.id}</div>
                      <div className="consumer-position">
                        Last read: offset {consumer.lastOffset}
                        {consumer.lastOffset < topicDetails.nextOffset - 1 && (
                          <span className="behind-indicator">
                            ({topicDetails.nextOffset - 1 - consumer.lastOffset} behind)
                          </span>
                        )}
                      </div>
                    </div>
                  ))}
                </div>
              ) : (
                <p className="no-consumers">No consumers for this topic yet.</p>
              )}
            </div>
          </div>

          <button 
            onClick={() => setSelectedTopic(null)} 
            className="close-details"
          >
            ✕ Close Details
          </button>
        </div>
      )}

      <div className="explanation">
        <p><strong>Key Concepts Shown Here:</strong></p>
        <ul>
          <li><strong>Topics:</strong> Categories where messages are stored</li>
          <li><strong>Offsets:</strong> Sequential numbers assigned to each message</li>
          <li><strong>Consumers:</strong> Applications reading messages, each tracking their position</li>
          <li><strong>Consumer Lag:</strong> How many messages a consumer is behind</li>
        </ul>
      </div>

      <style jsx>{`
        .dashboard-section {
          border: 2px solid #FF9800;
          border-radius: 8px;
          padding: 20px;
          margin: 20px 0;
          background: #fffbf0;
        }
        
        .explanation {
          background: #fff3e0;
          padding: 15px;
          border-radius: 5px;
          margin: 15px 0;
          border-left: 4px solid #FF9800;
        }
        
        .system-overview {
          margin: 20px 0;
          padding: 20px;
          background: white;
          border-radius: 8px;
          border: 1px solid #ddd;
        }
        
        .stats-grid {
          display: grid;
          grid-template-columns: repeat(auto-fit, minmax(150px, 1fr));
          gap: 20px;
          margin: 20px 0;
        }
        
        .stat-card {
          text-align: center;
          padding: 20px;
          background: #f5f5f5;
          border-radius: 8px;
          border: 2px solid #FF9800;
        }
        
        .stat-number {
          font-size: 2em;
          font-weight: bold;
          color: #FF9800;
        }
        
        .stat-label {
          color: #666;
          margin-top: 5px;
        }
        
        .refresh-info {
          display: flex;
          align-items: center;
          gap: 15px;
          margin-top: 15px;
        }
        
        .refresh-button {
          background: #FF9800;
          color: white;
          padding: 8px 16px;
          border: none;
          border-radius: 5px;
          cursor: pointer;
        }
        
        .refresh-button:hover:not(:disabled) {
          background: #F57C00;
        }
        
        .refresh-button:disabled {
          background: #ccc;
          cursor: not-allowed;
        }
        
        .last-refresh {
          color: #666;
          font-size: 14px;
        }
        
        .topics-section {
          margin: 20px 0;
        }
        
        .no-topics {
          text-align: center;
          color: #666;
          padding: 40px;
          background: #f9f9f9;
          border-radius: 8px;
        }
        
        .topics-list {
          display: grid;
          gap: 15px;
        }
        
        .topic-card {
          background: white;
          border: 2px solid #ddd;
          border-radius: 8px;
          padding: 20px;
          cursor: pointer;
          transition: all 0.2s;
        }
        
        .topic-card:hover {
          border-color: #FF9800;
          box-shadow: 0 2px 8px rgba(255, 152, 0, 0.2);
        }
        
        .topic-card.selected {
          border-color: #FF9800;
          background: #fff3e0;
        }
        
        .topic-header {
          display: flex;
          justify-content: space-between;
          align-items: center;
          margin-bottom: 15px;
        }
        
        .topic-header h4 {
          margin: 0;
          color: #333;
        }
        
        .message-count {
          background: #FF9800;
          color: white;
          padding: 4px 12px;
          border-radius: 15px;
          font-size: 14px;
          font-weight: bold;
        }
        
        .topic-stats {
          display: flex;
          gap: 20px;
          margin-bottom: 15px;
        }
        
        .stat {
          display: flex;
          flex-direction: column;
        }
        
        .stat-label {
          font-size: 12px;
          color: #666;
          text-transform: uppercase;
        }
        
        .stat-value {
          font-weight: bold;
          color: #333;
        }
        
        .consumers-preview {
          border-top: 1px solid #eee;
          padding-top: 15px;
          font-size: 14px;
        }
        
        .consumer-info {
          display: flex;
          justify-content: space-between;
          margin: 5px 0;
          padding: 5px;
          background: #f9f9f9;
          border-radius: 3px;
        }
        
        .consumer-id {
          font-family: monospace;
          color: #2196F3;
        }
        
        .consumer-offset {
          color: #666;
          font-size: 12px;
        }
        
        .topic-details {
          background: white;
          border: 2px solid #FF9800;
          border-radius: 8px;
          padding: 20px;
          margin: 20px 0;
        }
        
        .details-grid {
          display: grid;
          grid-template-columns: repeat(auto-fit, minmax(300px, 1fr));
          gap: 20px;
          margin: 20px 0;
        }
        
        .detail-card {
          background: #f9f9f9;
          padding: 20px;
          border-radius: 8px;
          border: 1px solid #ddd;
        }
        
        .detail-card h4 {
          margin-top: 0;
          color: #FF9800;
        }
        
        .consumers-detail {
          margin-top: 15px;
        }
        
        .consumer-detail {
          background: white;
          padding: 10px;
          border-radius: 5px;
          margin: 10px 0;
          border-left: 3px solid #2196F3;
        }
        
        .consumer-name {
          font-family: monospace;
          font-weight: bold;
          color: #2196F3;
        }
        
        .consumer-position {
          font-size: 14px;
          color: #666;
          margin-top: 5px;
        }
        
        .behind-indicator {
          color: #f44336;
          font-weight: bold;
        }
        
        .no-consumers {
          color: #999;
          font-style: italic;
        }
        
        .close-details {
          background: #f44336;
          color: white;
          padding: 8px 16px;
          border: none;
          border-radius: 5px;
          cursor: pointer;
          margin-top: 15px;
        }
        
        h2 {
          color: #F57C00;
          margin-top: 0;
        }
        
        h3 {
          color: #F57C00;
        }
        
        ul {
          margin: 10px 0;
          padding-left: 20px;
        }
        
        li {
          margin: 5px 0;
        }
      `}</style>
    </div>
  );
}
