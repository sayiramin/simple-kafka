import axios from 'axios';

/**
 * KAFKA CLIENT API
 * 
 * This module handles communication with our Kafka broker.
 * In real Kafka, clients use a binary protocol, but we're using HTTP for simplicity.
 */

const API_BASE = 'http://localhost:3001/api';

// Create axios instance with default config
const api = axios.create({
  baseURL: API_BASE,
  timeout: 5000,
});

/**
 * PRODUCER CLIENT
 * 
 * This function sends messages to topics.
 * It's like a simplified version of Kafka's producer client.
 */
export const produceMessage = async (topic: string, data: any) => {
  console.log(`🚀 CLIENT: Producing message to topic "${topic}"`);
  
  try {
    const response = await api.post('/produce', {
      topic,
      data
    });
    
    console.log('✅ CLIENT: Message produced successfully');
    return response.data;
  } catch (error) {
    console.error('❌ CLIENT: Failed to produce message:', error);
    throw error;
  }
};

/**
 * CONSUMER CLIENT
 * 
 * This function reads messages from topics.
 * It's like a simplified version of Kafka's consumer client.
 */
export const consumeMessages = async (
  topic: string, 
  consumerId: string, 
  maxMessages: number = 10
) => {
  console.log(`📥 CLIENT: Consuming messages from topic "${topic}" as consumer "${consumerId}"`);
  
  try {
    const response = await api.get(`/consume/${topic}`, {
      params: {
        consumerId,
        maxMessages
      }
    });
    
    console.log(`✅ CLIENT: Received ${response.data.messages.length} messages`);
    return response.data;
  } catch (error) {
    console.error('❌ CLIENT: Failed to consume messages:', error);
    throw error;
  }
};

/**
 * TOPIC MANAGEMENT
 * 
 * Functions to inspect topics and their state
 */
export const getTopics = async () => {
  try {
    const response = await api.get('/topics');
    return response.data;
  } catch (error) {
    console.error('❌ CLIENT: Failed to get topics:', error);
    throw error;
  }
};

export const getTopicInfo = async (topic: string) => {
  try {
    const response = await api.get(`/topics/${topic}`);
    return response.data;
  } catch (error) {
    console.error(`❌ CLIENT: Failed to get info for topic "${topic}":`, error);
    throw error;
  }
};

export const getTopicMessages = async (topic: string) => {
  try {
    const response = await api.get(`/topics/${topic}/messages`);
    return response.data;
  } catch (error) {
    console.error(`❌ CLIENT: Failed to get messages for topic "${topic}":`, error);
    throw error;
  }
};

/**
 * WEBSOCKET CONNECTION
 * 
 * For real-time updates when new messages arrive
 */
export const createWebSocketConnection = (onMessage: (data: any) => void) => {
  const ws = new WebSocket('ws://localhost:3001');
  
  ws.onopen = () => {
    console.log('🔌 CLIENT: WebSocket connected');
  };
  
  ws.onmessage = (event) => {
    try {
      const data = JSON.parse(event.data);
      console.log('📨 CLIENT: Received WebSocket message:', data);
      onMessage(data);
    } catch (error) {
      console.error('❌ CLIENT: Failed to parse WebSocket message:', error);
    }
  };
  
  ws.onclose = () => {
    console.log('🔌 CLIENT: WebSocket disconnected');
  };
  
  ws.onerror = (error) => {
    console.error('❌ CLIENT: WebSocket error:', error);
  };
  
  return ws;
};
