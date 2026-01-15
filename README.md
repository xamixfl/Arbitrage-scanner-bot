# Futures Arbitrage Scanner Bot

Telegram bot that scans for arbitrage opportunities on **USDT perpetual futures** across multiple exchanges (Bitget, BingX, Gate.io, Binance, LBank, MEXC).

### Features

- Real-time scanning of **32+ high-volume USDT perpetual pairs** (BTC, ETH, SOL, DOGE, PEPE, SHIB, WIF, BONK, FLOKI, POPCAT, TON, SUI, etc.)
- Detects price differences between exchanges
- Calculates **net profit** after fees (taker/maker)
- Filters by:
  - Minimum profit (supports negative values for testing)
  - Liquidity in order book
  - Maximum ATR (volatility)
  - Maximum slippage
  - Minimum correlation with BTC
  - Minimum spread duration
  - 24h trading volume
- Detailed logging of every step and every discarded opportunity (`spreads.log`)
- Inline Telegram menu for changing filters on the fly
- Supports negative profit thresholds (useful for debugging and low-spread markets)

### Screenshots / Example Notification
