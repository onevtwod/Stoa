const WebSocket = require('ws');
const express = require('express');

const PORT = process.env.PORT || 8080;
const VENUE = process.env.VENUE || 'okx';
const SYMBOLS = (process.env.SYMBOLS || 'BTC-USDT,ETH-USDT').split(',');
const RATE = parseInt(process.env.RATE || '800'); // messages per minute

const app = express();
const server = app.listen(PORT, () => {
    console.log(`Mock ${VENUE} venue server running on port ${PORT}`);
});

const wss = new WebSocket.Server({ server, path: '/ws' });

// Mock data generators
const generateTrade = (symbol) => [
    {
        arg: {
            channel: 'trades',
            instId: symbol
        },
        data: [
            {
                instId: symbol,
                tradeId: Math.floor(Math.random() * 1000000).toString(),
                px: (Math.random() * 50000 + 20000).toFixed(2),
                sz: (Math.random() * 10 + 0.1).toFixed(6),
                side: Math.random() > 0.5 ? 'buy' : 'sell',
                ts: Date.now().toString()
            }
        ],
        ts: Date.now().toString()
    }
];

const generateBooks5 = (symbol) => [
    {
        arg: {
            channel: 'books5',
            instId: symbol
        },
        data: [
            {
                instId: symbol,
                asks: [
                    [(Math.random() * 50000 + 20000).toFixed(2), (Math.random() * 10 + 0.1).toFixed(6), '0', '1'],
                    [(Math.random() * 50000 + 20000).toFixed(2), (Math.random() * 10 + 0.1).toFixed(6), '0', '1'],
                    [(Math.random() * 50000 + 20000).toFixed(2), (Math.random() * 10 + 0.1).toFixed(6), '0', '1'],
                    [(Math.random() * 50000 + 20000).toFixed(2), (Math.random() * 10 + 0.1).toFixed(6), '0', '1'],
                    [(Math.random() * 50000 + 20000).toFixed(2), (Math.random() * 10 + 0.1).toFixed(6), '0', '1']
                ],
                bids: [
                    [(Math.random() * 50000 + 20000).toFixed(2), (Math.random() * 10 + 0.1).toFixed(6), '0', '1'],
                    [(Math.random() * 50000 + 20000).toFixed(2), (Math.random() * 10 + 0.1).toFixed(6), '0', '1'],
                    [(Math.random() * 50000 + 20000).toFixed(2), (Math.random() * 10 + 0.1).toFixed(6), '0', '1'],
                    [(Math.random() * 50000 + 20000).toFixed(2), (Math.random() * 10 + 0.1).toFixed(6), '0', '1'],
                    [(Math.random() * 50000 + 20000).toFixed(2), (Math.random() * 10 + 0.1).toFixed(6), '0', '1']
                ],
                ts: Date.now().toString(),
                checksum: Math.floor(Math.random() * 1000000000)
            }
        ],
        ts: Date.now().toString()
    }
];

// WebSocket connection handling
wss.on('connection', (ws) => {
    console.log(`New WebSocket connection for ${VENUE}`);

    let messageCount = 0;
    const interval = setInterval(() => {
        if (ws.readyState === WebSocket.OPEN) {
            const symbol = SYMBOLS[Math.floor(Math.random() * SYMBOLS.length)];
            const messageType = Math.random();

            let message;
            if (messageType < 0.5) {
                message = generateTrade(symbol);
            } else {
                message = generateBooks5(symbol);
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
