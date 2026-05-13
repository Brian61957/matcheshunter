require('dotenv').config();
const express = require('express');
const session = require('express-session');
const WebSocket = require('ws');
const http = require('http');
const crypto = require('crypto');

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

// Session management
app.use(session({
    secret: process.env.SESSION_SECRET || crypto.randomBytes(32).toString('hex'),
    resave: false,
    saveUninitialized: true,
    cookie: { secure: false, maxAge: 24 * 60 * 60 * 1000 }
}));

app.use(express.json());
app.use(express.static('public'));

// Store user sessions and their Deriv connections
const userSessions = new Map();

// Deriv WebSocket endpoint
const DERIV_WS_URL = 'wss://ws.derivws.com/websockets/v3?app_id=1089';

// Market categories for intelligent filtering
const MARKET_CATEGORIES = {
    VOLATILITY: ['R_10', 'R_25', 'R_50', 'R_75', 'R_100'],
    JUMP: ['1HZ10V', '1HZ25V', '1HZ50V', '1HZ75V', '1HZ100V'],
    BOOM_CRASH: ['BOOM300', 'BOOM500', 'CRASH300', 'CRASH500'],
    RANGE_BREAK: ['RDB10', 'RDB25', 'RDB50', 'RDB75', 'RDB100'],
    STEP: ['STEP_INDEX_10', 'STEP_INDEX_25', 'STEP_INDEX_50', 'STEP_INDEX_100'],
    DRIFT_SWITCHING: ['DRIFT_SWITCHING_10', 'DRIFT_SWITCHING_25', 'DRIFT_SWITCHING_50', 'DRIFT_SWITCHING_100']
};

class DerivAIAnalyzer {
    constructor(userId, wsConnection) {
        this.userId = userId;
        this.derivWs = wsConnection;
        this.marketData = new Map(); // Store tick data per market
        this.analysisResults = new Map();
        this.isScanning = false;
        this.scanProgress = 0;
        this.availableMarkets = [];
        this.subscribedMarkets = new Set();
        this.lastDigitsHistory = new Map(); // Per market digit history
        this.marketStability = new Map();
    }

    async loadAvailableMarkets() {
        return new Promise((resolve) => {
            const timeout = setTimeout(() => resolve(this.getDefaultMarkets()), 5000);
            
            this.derivWs.send(JSON.stringify({
                active_symbols: "brief",
                product_type: "synthetic"
            }));
            
            const handler = (data) => {
                const msg = JSON.parse(data);
                if (msg.active_symbols) {
                    clearTimeout(timeout);
                    const markets = msg.active_symbols
                        .filter(sym => sym.market === "synthetic")
                        .map(sym => sym.symbol);
                    this.availableMarkets = markets;
                    resolve(markets);
                    this.derivWs.removeListener('message', handler);
                }
            };
            this.derivWs.on('message', handler);
        });
    }

    // Core AI Analysis Engine - Digit Probability with Deep Pattern Recognition
    analyzeMarketDigits(market, digits) {
        if (digits.length < 20) return null;
        
        const recent = digits.slice(-50);
        const patterns = {
            frequency: this.calculateFrequency(recent),
            momentum: this.calculateMomentum(recent),
            cycles: this.detectCycles(recent),
            consecutive: this.analyzeConsecutivePatterns(recent),
            volatility: this.calculateVolatility(digits),
            noise: this.filterNoise(recent),
            probability: null,
            stabilityScore: 0
        };
        
        // Advanced probability calculation
        patterns.probability = this.calculateAdvancedProbability(patterns);
        patterns.stabilityScore = this.calculateStabilityScore(patterns);
        
        // Determine best digit
        const bestDigit = this.findBestDigit(patterns);
        if (!bestDigit) return null;
        
        // Determine optimal tick duration based on volatility and pattern strength
        const optimalTicks = this.determineOptimalTicks(patterns, market);
        
        return {
            market: market,
            digit: bestDigit.digit,
            confidence: bestDigit.confidence,
            stabilityScore: patterns.stabilityScore,
            optimalTicks: optimalTicks,
            signalQuality: this.getSignalQuality(bestDigit.confidence, patterns.stabilityScore),
            patterns: patterns,
            timestamp: Date.now()
        };
    }
    
    calculateFrequency(digits) {
        const freq = Array(10).fill(0);
        for (let d of digits) freq[d]++;
        const total = digits.length;
        return freq.map(f => f / total);
    }
    
    calculateMomentum(digits) {
        const momentum = Array(10).fill(0);
        // Check for repeating patterns
        for (let i = digits.length - 6; i < digits.length - 1; i++) {
            if (digits[i] === digits[i + 1]) {
                momentum[digits[i]] += 0.12;
            }
            if (digits[i] === digits[i + 1] && digits[i] === digits[i + 2]) {
                momentum[digits[i]] += 0.2;
            }
        }
        // Recent digit bias
        if (digits.length > 0) {
            momentum[digits[digits.length - 1]] += 0.08;
        }
        return momentum;
    }
    
    detectCycles(digits) {
        const cycles = Array(10).fill(0);
        // Detect periodicity (simple autocorrelation)
        for (let period = 2; period <= 8; period++) {
            let matches = 0;
            for (let i = period; i < digits.length; i++) {
                if (digits[i] === digits[i - period]) matches++;
            }
            if (matches / (digits.length - period) > 0.4) {
                const lastDigit = digits[digits.length - 1];
                cycles[lastDigit] += 0.15;
            }
        }
        return cycles;
    }
    
    analyzeConsecutivePatterns(digits) {
        const patterns = Array(10).fill(0);
        let consecutiveCount = 1;
        for (let i = digits.length - 2; i >= 0; i--) {
            if (digits[i] === digits[i + 1]) {
                consecutiveCount++;
                if (consecutiveCount >= 2) {
                    patterns[digits[i]] += 0.05 * consecutiveCount;
                }
            } else {
                break;
            }
        }
        return patterns;
    }
    
    calculateVolatility(digits) {
        if (digits.length < 30) return 1;
        const recent = digits.slice(-30);
        let changes = 0;
        for (let i = 1; i < recent.length; i++) {
            changes += Math.abs(recent[i] - recent[i - 1]);
        }
        return changes / (recent.length - 1);
    }
    
    filterNoise(digits) {
        // Apply moving average smoothing
        const smoothed = [];
        for (let i = 2; i < digits.length - 2; i++) {
            const avg = (digits[i-2] + digits[i-1] + digits[i] + digits[i+1] + digits[i+2]) / 5;
            smoothed.push(Math.round(avg));
        }
        return smoothed;
    }
    
    calculateAdvancedProbability(patterns) {
        const scores = Array(10).fill(0);
        // Weighted combination of all pattern components
        for (let i = 0; i < 10; i++) {
            scores[i] = 
                patterns.frequency[i] * 0.35 +
                patterns.momentum[i] * 0.25 +
                patterns.cycles[i] * 0.20 +
                patterns.consecutive[i] * 0.20;
        }
        
        // Normalize
        const sum = scores.reduce((a, b) => a + b, 0);
        if (sum === 0) return null;
        return scores.map(s => s / sum);
    }
    
    calculateStabilityScore(patterns) {
        // Lower entropy = more stable
        let entropy = 0;
        for (let prob of patterns.probability) {
            if (prob > 0) entropy -= prob * Math.log2(prob);
        }
        const maxEntropy = Math.log2(10);
        const stability = 1 - (entropy / maxEntropy);
        
        // Factor in volatility
        const volFactor = Math.max(0, 1 - patterns.volatility / 5);
        
        return (stability * 0.6 + volFactor * 0.4);
    }
    
    findBestDigit(patterns) {
        const probabilities = patterns.probability;
        if (!probabilities) return null;
        
        let bestDigit = 0;
        let bestProb = 0;
        
        for (let i = 0; i < 10; i++) {
            const adjustedProb = probabilities[i] * (0.7 + patterns.stabilityScore * 0.3);
            if (adjustedProb > bestProb) {
                bestProb = adjustedProb;
                bestDigit = i;
            }
        }
        
        const confidence = bestProb * 100;
        return { digit: bestDigit, confidence: Math.min(95, Math.max(45, confidence)) };
    }
    
    determineOptimalTicks(patterns, market) {
        // Adaptive duration based on volatility and pattern strength
        const stability = patterns.stabilityScore;
        const volatility = patterns.volatility;
        
        // Base duration on market type
        let baseTicks = 3;
        if (market.includes('VOLATILITY') || market.includes('R_')) {
            baseTicks = volatility > 3 ? 2 : 4;
        } else if (market.includes('JUMP') || market.includes('1HZ')) {
            baseTicks = 2;
        } else if (market.includes('BOOM') || market.includes('CRASH')) {
            baseTicks = volatility > 2.5 ? 3 : 5;
        }
        
        // Adjust based on stability
        if (stability > 0.7) baseTicks += 1;
        if (stability < 0.4) baseTicks = Math.max(2, baseTicks - 1);
        
        // Clamp between 2 and 10
        return Math.min(10, Math.max(2, baseTicks));
    }
    
    getSignalQuality(confidence, stability) {
        const score = (confidence / 100) * 0.6 + stability * 0.4;
        if (score > 0.8) return 'EXCELLENT';
        if (score > 0.65) return 'HIGH';
        if (score > 0.5) return 'MODERATE';
        return 'LOW';
    }
    
    async scanAllMarkets(progressCallback) {
        this.isScanning = true;
        this.scanProgress = 0;
        
        // Load all available markets dynamically
        const markets = await this.loadAvailableMarkets();
        const results = [];
        
        for (let i = 0; i < markets.length; i++) {
            const market = markets[i];
            progressCallback(market, i, markets.length);
            
            // Get or initialize digit history for this market
            let digits = this.lastDigitsHistory.get(market) || [];
            
            if (digits.length >= 30) {
                const analysis = this.analyzeMarketDigits(market, digits);
                if (analysis && analysis.confidence > 55) {
                    results.push(analysis);
                }
            }
            
            this.scanProgress = ((i + 1) / markets.length) * 100;
            await this.delay(100); // Prevent overwhelming API
        }
        
        // Sort by confidence and stability
        results.sort((a, b) => {
            const scoreA = (a.confidence / 100) * 0.6 + a.stabilityScore * 0.4;
            const scoreB = (b.confidence / 100) * 0.6 + b.stabilityScore * 0.4;
            return scoreB - scoreA;
        });
        
        this.isScanning = false;
        return results;
    }
    
    async subscribeToMarket(market) {
        if (!this.subscribedMarkets.has(market)) {
            this.derivWs.send(JSON.stringify({ ticks: market, subscribe: 1 }));
            this.subscribedMarkets.add(market);
            this.lastDigitsHistory.set(market, []);
        }
    }
    
    updateTickData(market, tick) {
        let digits = this.lastDigitsHistory.get(market) || [];
        const price = tick.quote;
        const lastDigit = Math.floor(Math.abs(price) % 10);
        digits.push(lastDigit);
        if (digits.length > 200) digits.shift();
        this.lastDigitsHistory.set(market, digits);
    }
    
    delay(ms) {
        return new Promise(resolve => setTimeout(resolve, ms));
    }
    
    getDefaultMarkets() {
        return [
            ...MARKET_CATEGORIES.VOLATILITY,
            ...MARKET_CATEGORIES.JUMP,
            ...MARKET_CATEGORIES.BOOM_CRASH,
            ...MARKET_CATEGORIES.RANGE_BREAK,
            ...MARKET_CATEGORIES.STEP,
            ...MARKET_CATEGORIES.DRIFT_SWITCHING
        ];
    }
}

// WebSocket connection handling
wss.on('connection', (clientWs, req) => {
    const sessionId = req.session?.id || crypto.randomBytes(16).toString('hex');
    
    if (!userSessions.has(sessionId)) {
        userSessions.set(sessionId, {
            derivWs: null,
            analyzer: null,
            authenticated: false,
            token: null,
            riskSettings: {
                stake: 10,
                maxConsecutiveLosses: 3,
                stopLoss: -50,
                takeProfit: 100,
                dailyTarget: 200,
                dailyLossLimit: -100
            },
            tradeStats: {
                wins: 0,
                losses: 0,
                consecutiveLosses: 0,
                dailyPL: 0,
                lastReset: Date.now()
            }
        });
    }
    
    const userData = userSessions.get(sessionId);
    
    clientWs.on('message', async (message) => {
        const data = JSON.parse(message);
        
        switch (data.type) {
            case 'authorize':
                if (data.token) {
                    userData.token = data.token;
                    await connectToDeriv(userData, sessionId);
                    clientWs.send(JSON.stringify({ type: 'auth_status', success: true }));
                }
                break;
                
            case 'scan_markets':
                if (userData.analyzer && userData.analyzer.isScanning) {
                    clientWs.send(JSON.stringify({ type: 'scan_error', message: 'Scan already in progress' }));
                    return;
                }
                
                clientWs.send(JSON.stringify({ type: 'scan_started' }));
                
                const results = await userData.analyzer.scanAllMarkets((market, current, total) => {
                    clientWs.send(JSON.stringify({
                        type: 'scan_progress',
                        market: market,
                        current: current,
                        total: total,
                        percent: (current / total) * 100
                    }));
                });
                
                const bestSignal = results[0] || null;
                clientWs.send(JSON.stringify({
                    type: 'scan_complete',
                    results: results.slice(0, 10),
                    best: bestSignal,
                    totalMarkets: results.length
                }));
                break;
                
            case 'update_risk':
                userData.riskSettings = { ...userData.riskSettings, ...data.settings };
                clientWs.send(JSON.stringify({ type: 'risk_updated', settings: userData.riskSettings }));
                break;
                
            case 'execute_trade':
                if (!userData.analyzer) break;
                
                const { market, digit, duration, amount } = data;
                userData.analyzer.derivWs.send(JSON.stringify({
                    proposal: 1,
                    amount: amount,
                    basis: 'payout',
                    contract_type: 'DIGITMATCH',
                    currency: 'USD',
                    duration: duration,
                    duration_unit: 't',
                    symbol: market,
                    barrier: digit.toString()
                }));
                
                // Store pending trade for response handling
                userData.pendingTrade = { digit, duration, amount, market };
                break;
                
            case 'change_market_subscription':
                if (userData.analyzer) {
                    await userData.analyzer.subscribeToMarket(data.market);
                }
                break;
        }
    });
    
    function connectToDeriv(userData, sessionId) {
        return new Promise((resolve) => {
            const derivWs = new WebSocket(DERIV_WS_URL);
            
            derivWs.on('open', () => {
                derivWs.send(JSON.stringify({ authorize: userData.token }));
            });
            
            derivWs.on('message', (data) => {
                const msg = JSON.parse(data);
                
                if (msg.authorize) {
                    userData.authenticated = true;
                    userData.analyzer = new DerivAIAnalyzer(sessionId, derivWs);
                    clientWs.send(JSON.stringify({
                        type: 'connected',
                        balance: msg.authorize.balance,
                        loginid: msg.authorize.loginid
                    }));
                    resolve(true);
                }
                
                if (msg.ticks && userData.analyzer) {
                    userData.analyzer.updateTickData(msg.ticks.symbol, msg.ticks);
                    clientWs.send(JSON.stringify({
                        type: 'tick',
                        market: msg.ticks.symbol,
                        tick: msg.ticks
                    }));
                }
                
                if (msg.proposal && userData.pendingTrade) {
                    clientWs.send(JSON.stringify({
                        type: 'proposal_ready',
                        proposal: msg.proposal,
                        trade: userData.pendingTrade
                    }));
                }
                
                if (msg.buy) {
                    clientWs.send(JSON.stringify({
                        type: 'trade_executed',
                        contract: msg.buy
                    }));
                    delete userData.pendingTrade;
                }
                
                if (msg.contract && msg.contract.is_sold) {
                    const profit = msg.contract.profit;
                    userData.tradeStats.dailyPL += profit;
                    if (profit > 0) {
                        userData.tradeStats.wins++;
                        userData.tradeStats.consecutiveLosses = 0;
                    } else {
                        userData.tradeStats.losses++;
                        userData.tradeStats.consecutiveLosses++;
                    }
                    
                    clientWs.send(JSON.stringify({
                        type: 'contract_result',
                        profit: profit,
                        stats: userData.tradeStats
                    }));
                }
                
                if (msg.balance) {
                    clientWs.send(JSON.stringify({
                        type: 'balance_update',
                        balance: msg.balance.balance
                    }));
                }
            });
            
            derivWs.on('error', (err) => {
                clientWs.send(JSON.stringify({ type: 'error', message: err.message }));
            });
            
            userData.derivWs = derivWs;
        });
    }
    
    clientWs.on('close', () => {
        if (userData.derivWs) {
            userData.derivWs.close();
        }
    });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
    console.log(`🚀 Deriv AI Trading Tool running on http://localhost:${PORT}`);
});