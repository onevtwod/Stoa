const WebSocket = require('ws');
const express = require('express');

const PORT = process.env.PORT || 8080;
const VENUE = process.env.VENUE || 'binance';
const SYMBOLS = (process.env.SYMBOLS || 'BTCUSDT,ETHUSDT').split(',');
const RATE = parseInt(process.env.RATE || '1000'); // messages per minute

const app = express();
const server = app.listen(PORT, () => {
    console.log(`Mock ${VENUE} venue server running on port ${PORT}`);
});

const wss = new WebSocket.Server({ server, path: '/ws' });

// Mock data generators
const generateTrade = (symbol) => ({
    stream: `${symbol.toLowerCase()}@trade`,
    data: {
        e: 'trade',
        E: Date.now(),
        s: symbol,
        t: Math.floor(Math.random() * 1000000),
        p: (Math.random() * 50000 + 20000).toFixed(8),
        q: (Math.random() * 10 + 0.1).toFixed(8),
        b: Math.floor(Math.random() * 1000000),
        a: Math.floor(Math.random() * 1000000),
        T: Date.now(),
        m: Math.random() > 0.5,
        M: true
    }
});

const generateBookTicker = (symbol) => ({
    stream: `${symbol.toLowerCase()}@bookTicker`,
    data: {
        u: Math.floor(Math.random() * 1000000),
        s: symbol,
        b: (Math.random() * 50000 + 20000).toFixed(8),
        B: (Math.random() * 10 + 0.1).toFixed(8),
        a: (Math.random() * 50000 + 20000).toFixed(8),
        A: (Math.random() * 10 + 0.1).toFixed(8)
    }
});

const generateDepth = (symbol) => ({
    stream: `${symbol.toLowerCase()}@depth@100ms`,
    data: {
        e: 'depthUpdate',
        E: Date.now(),
        s: symbol,
        U: Math.floor(Math.random() * 1000000),
        u: Math.floor(Math.random() * 1000000),
        b: [
            [(Math.random() * 50000 + 20000).toFixed(8), (Math.random() * 10 + 0.1).toFixed(8)],
            [(Math.random() * 50000 + 20000).toFixed(8), (Math.random() * 10 + 0.1).toFixed(8)]
        ],
        a: [
            [(Math.random() * 50000 + 20000).toFixed(8), (Math.random() * 10 + 0.1).toFixed(8)],
            [(Math.random() * 50000 + 20000).toFixed(8), (Math.random() * 10 + 0.1).toFixed(8)]
        ]
    }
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
                message = generateTrade(symbol);
            } else if (messageType < 0.8) {
                message = generateBookTicker(symbol);
            } else {
                message = generateDepth(symbol);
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
