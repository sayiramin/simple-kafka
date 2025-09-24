#!/bin/bash

echo "🚀 Setting up Simple Kafka Learning System..."
echo "=============================================="

# Check if Node.js is installed
if ! command -v node &> /dev/null; then
    echo "❌ Node.js is not installed. Please install Node.js 18+ first."
    exit 1
fi

# Check Node.js version
NODE_VERSION=$(node -v | cut -d'v' -f2 | cut -d'.' -f1)
if [ "$NODE_VERSION" -lt 18 ]; then
    echo "❌ Node.js version 18+ required. Current version: $(node -v)"
    exit 1
fi

echo "✅ Node.js version: $(node -v)"

# Install root dependencies
echo ""
echo "📦 Installing root dependencies..."
npm install

# Install server dependencies
echo ""
echo "📦 Installing server dependencies..."
cd server
npm install
cd ..

# Install client dependencies
echo ""
echo "📦 Installing client dependencies..."
cd client
npm install
cd ..

echo ""
echo "🎉 Setup complete!"
echo "=================="
echo ""
echo "🚀 To start the system:"
echo "   npm run dev"
echo ""
echo "📖 Then open your browser to:"
echo "   http://localhost:3000"
echo ""
echo "🎯 What you'll see:"
echo "   • Producer interface to send messages"
echo "   • Consumer interface to read messages"
echo "   • Dashboard to monitor the system"
echo "   • Real-time updates via WebSocket"
echo ""
echo "📚 Check README.md for detailed learning guide!"
echo ""
