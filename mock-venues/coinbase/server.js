const WebSocket = require('ws');
const express = require('express');

const PORT = process.env.PORT || 8080;
const VENUE = process.env.VENUE || 'coinbase';
const SYMBOLS = (process.env.SYMBOLS || 'BTC-USD,ETH-USD').split(',');
const RATE = parseInt(process.env.RATE || '600'); // messages per minute

const app = express();
const server = app.listen(PORT, () => {
    console.log(`Mock ${VENUE} venue server running on port ${PORT}`);
});

const wss = new WebSocket.Server({ server, path: '/ws' });

// Mock data generators
const generateMatch = (symbol) => ({
    type: 'match',
    trade_id: Math.floor(Math.random() * 1000000),
    maker_order_id: Math.random().toString(36).substring(7),
    taker_order_id: Math.random().toString(36).substring(7),
    side: Math.random() > 0.5 ? 'buy' : 'sell',
    size: (Math.random() * 10 + 0.1).toFixed(8),
    price: (Math.random() * 50000 + 20000).toFixed(2),
    product_id: symbol,
    sequence: Math.floor(Math.random() * 1000000),
    time: new Date().toISOString()
});

const generateTicker = (symbol) => ({
    type: 'ticker',
    trade_id: Math.floor(Math.random() * 1000000),
    sequence: Math.floor(Math.random() * 1000000),
    time: new Date().toISOString(),
    product_id: symbol,
    price: (Math.random() * 50000 + 20000).toFixed(2),
    side: Math.random() > 0.5 ? 'buy' : 'sell',
    last_size: (Math.random() * 10 + 0.1).toFixed(8),
    best_bid: (Math.random() * 50000 + 20000).toFixed(2),
    best_ask: (Math.random() * 50000 + 20000).toFixed(2)
});

const generateL2Update = (symbol) => ({
    type: 'l2update',
    product_id: symbol,
    time: new Date().toISOString(),
    changes: [
        [
            Math.random() > 0.5 ? 'buy' : 'sell',
            (Math.random() * 50000 + 20000).toFixed(2),
            (Math.random() * 10 + 0.1).toFixed(8)
        ],
        [
            Math.random() > 0.5 ? 'buy' : 'sell',
            (Math.random() * 50000 + 20000).toFixed(2),
            (Math.random() * 10 + 0.1).toFixed(8)
        ]
    ]
});

// WebSocket connection handling
wss.on('connection', (ws) => {
    console.log(`New WebSocket connection for ${VENUE}`);

    let messageCount = 0;
    const interval = setInterval(() => {
        if (ws.readyState === WebSocket.OPEN) {
            const symbol = SYMBOLS[Math.floor(Math.random() * SYMBOLS.length)];
            const messageType = Math.random();

            let message;
            if (messageType < 0.4) {
                message = generateMatch(symbol);
            } else if (messageType < 0.7) {
                message = generateTicker(symbol);
            } else {
                message = generateL2Update(symbol);
            }

            ws.send(JSON.stringify(message));
            messageCount++;

            if (messageCount % 1000 === 0) {
                console.log(`Sent ${messageCount} messages for ${VENUE}`);
            }
        } else {
            clearInterval(interval);
        }
    }, 60000 / RATE); // Convert rate to interval

    ws.on('close', () => {
        console.log(`WebSocket connection closed for ${VENUE}`);
        clearInterval(interval);
    });

    ws.on('error', (error) => {
        console.error(`WebSocket error for ${VENUE}:`, error);
        clearInterval(interval);
    });

    // Send ping every 30 seconds
    const pingInterval = setInterval(() => {
        if (ws.readyState === WebSocket.OPEN) {
            ws.ping();
        } else {
            clearInterval(pingInterval);
        }
    }, 30000);
});

// Health check endpoint
app.get('/health', (req, res) => {
    res.json({
        status: 'UP',
        venue: VENUE,
        symbols: SYMBOLS,
        rate: RATE,
        connections: wss.clients.size
    });
});

// Graceful shutdown
process.on('SIGTERM', () => {
    console.log('Shutting down mock venue server...');
    server.close(() => {
        process.exit(0);
    });
});
