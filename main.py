import ccxt
import time
import pandas as pd
import numpy as np
from datetime import datetime
import logging
import asyncio
import platform
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor

from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (
    Application,
    CommandHandler,
    CallbackQueryHandler,
    MessageHandler,
    ContextTypes,
    filters,
)

from config import settings

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[logging.FileHandler('arbitrage_futures_bot.log', encoding='utf-8'), logging.StreamHandler()]
)
logger = logging.getLogger(__name__)

spreads_logger = logging.getLogger('spreads')
spreads_handler = logging.FileHandler('spreads.log', encoding='utf-8')
spreads_handler.setLevel(logging.INFO)
spreads_handler.setFormatter(logging.Formatter('%(asctime)s - %(message)s'))
spreads_logger.addHandler(spreads_handler)
spreads_logger.propagate = False

class FuturesArbitrageScanner:
    def __init__(self):
        self.start_time = datetime.now()

        self.settings = {
            'min_profit_after_fees': 0.01,
            'trade_amount': 100,
            'buy_fee': 0.08,
            'sell_fee': 0.08,
            'scan_interval': 15,
            'min_spread_duration_seconds': 30,
            'min_24h_volume': 1000000,
        }

        self.entry_filters = {
            'liquidity_threshold': 50000,
            'max_atr_percent': 0.2,
            'max_slippage_percent': 0.15,
            'min_correlation': 0.75,
            'slippage_test_amount_usd': 50000,
        }

        self.all_symbols = [
            'BTC/USDT', 'ETH/USDT', 'SOL/USDT', 'XRP/USDT',
            'DOGE/USDT', 'PEPE/USDT', 'SHIB/USDT', 'BNB/USDT',
            'WIF/USDT', 'BONK/USDT', 'FLOKI/USDT', 'POPCAT/USDT',
            'TON/USDT', 'SUI/USDT', 'NOT/USDT', 'MEW/USDT',
            'AVAX/USDT', 'LINK/USDT', 'ADA/USDT', 'TRX/USDT',
            'NEAR/USDT', 'APT/USDT', 'DOT/USDT', 'MATIC/USDT',
            'LTC/USDT', 'BCH/USDT', 'UNI/USDT', 'AAVE/USDT',
            'OP/USDT', 'ARB/USDT', 'INJ/USDT', 'STX/USDT'
        ]

        self.exchange_configs = {
            'bitget': {
                'apiKey': settings.bitget_api_key,
                'secret': settings.bitget_secret,
                'enableRateLimit': True,
                'options': {'defaultType': 'swap'},
            },
            'bingx': {
                'apiKey': settings.bingx_api_key,
                'secret': settings.bingx_secret,
                'enableRateLimit': True,
                'options': {'defaultType': 'swap'},
            },
            'gate': {
                'apiKey': settings.gate_api_key,
                'secret': settings.gate_secret,
                'enableRateLimit': True,
                'options': {'defaultType': 'swap', 'defaultSettle': 'usdt'},
            },
            'binance': {
                'apiKey': settings.binance_api_key,
                'secret': settings.binance_secret,
                'enableRateLimit': True,
                'options': {'defaultType': 'future'},
            },
            'lbank': {
                'apiKey': settings.lbank_api_key,
                'secret': settings.lbank_secret,
                'enableRateLimit': True,
                'options': {'defaultType': 'swap'},
            },
            'mexc': {
                'apiKey': settings.mexc_api_key,
                'secret': settings.mexc_secret,
                'enableRateLimit': True,
                'options': {'defaultType': 'swap'},
            },
        }

        self.exchanges = {}
        self.opportunities_history = []
        self.scanning = False
        self.atr_cache = {}
        self.corr_cache = {}
        self.cache_ttl = 1800
        self.spread_history = defaultdict(list)
        self.executor = ThreadPoolExecutor(max_workers=1)

        self.initialize_exchanges()

    def initialize_exchanges(self):
        logger.info("Инициализация бирж...")
        connected = 0
        for name, config in self.exchange_configs.items():
            try:
                exchange_class = getattr(ccxt, name)
                exchange = exchange_class(config)
                exchange.load_markets()
                self.exchanges[name] = exchange
                logger.info(f"{name.upper()} подключена")
                connected += 1
            except Exception as e:
                logger.error(f"Ошибка подключения {name.upper()}: {str(e)}")

        logger.info(f"Подключено бирж: {connected}")
        logger.info(f"Пар для сканирования: {len(self.all_symbols)} (ручной список)")

    def calculate_atr_percent(self, exchange, symbol: str) -> float | None:
        key = f"{exchange.id}_{symbol}"
        if key in self.atr_cache and time.time() - self.atr_cache[key][1] < self.cache_ttl:
            return self.atr_cache[key][0]
        try:
            ohlcv = exchange.fetch_ohlcv(symbol, '1d', limit=15)
            df = pd.DataFrame(ohlcv, columns=['ts', 'o', 'h', 'l', 'c', 'v'])
            tr = pd.concat([
                df['h'] - df['l'],
                abs(df['h'] - df['c'].shift()),
                abs(df['l'] - df['c'].shift())
            ], axis=1).max(axis=1)
            atr = tr.rolling(14).mean().iloc[-1]
            price = df['c'].iloc[-1]
            atr_pct = (atr / price) * 100 if price > 0 else None
            self.atr_cache[key] = (atr_pct, time.time())
            return atr_pct
        except Exception as e:
            spreads_logger.info("ATR ошибка для %s: %s", symbol, e)
            return None

    def calculate_correlation_with_btc(self, exchange, symbol: str) -> float | None:
        key = f"{exchange.id}_{symbol}"
        if key in self.corr_cache and time.time() - self.corr_cache[key][1] < self.cache_ttl:
            return self.corr_cache[key][0]
        if symbol == 'BTC/USDT':
            return 1.0
        try:
            limit = 90
            ohlcv1 = exchange.fetch_ohlcv(symbol, '1d', limit=limit)
            ohlcv_btc = exchange.fetch_ohlcv('BTC/USDT', '1d', limit=limit)
            df1 = pd.DataFrame(ohlcv1, columns=['ts', 'o', 'h', 'l', 'c', 'v'])['c']
            df_btc = pd.DataFrame(ohlcv_btc, columns=['ts', 'o', 'h', 'l', 'c', 'v'])['c']
            corr = df1.pct_change().corr(df_btc.pct_change())
            self.corr_cache[key] = (corr, time.time())
            return corr
        except Exception as e:
            spreads_logger.info("Корреляция ошибка для %s: %s", symbol, e)
            return None

    def check_liquidity_and_slippage(self, orderbook: dict, side: str, amount_usd: float):
        levels = orderbook['asks'] if side == 'buy' else orderbook['bids']
        cumulative = 0.0
        final_price = levels[0][0] if levels else None
        for price, vol in levels[:50]:
            cumulative += price * vol
            final_price = price
            if cumulative >= amount_usd:
                break
        if cumulative < amount_usd or final_price is None:
            return False, None
        slippage = abs(final_price - levels[0][0]) / levels[0][0] * 100
        return True, slippage

    def scan_quick_opportunities(self):
        opportunities = []
        current_time = time.time()

        spreads_logger.info("=== НАЧАЛО СКАНИРОВАНИЯ ===")
        spreads_logger.info("Пар для сканирования: %s", len(self.all_symbols))

        for symbol in self.all_symbols:
            spreads_logger.info("--- Обработка пары: %s ---", symbol)

            market_data = {}
            orderbooks = {}
            for name, ex in self.exchanges.items():
                try:
                    ticker = ex.fetch_ticker(symbol)
                    if ticker['ask'] is None or ticker['bid'] is None:
                        spreads_logger.info("  %s: цены None (пара не торгуется или нет доступа)", name.upper())
                        continue
                    ob = ex.fetch_order_book(symbol, limit=50)
                    market_data[name] = {'bid': ticker['bid'], 'ask': ticker['ask']}
                    orderbooks[name] = ob
                    spreads_logger.info("  %s: ask %.8f, bid %.8f", name.upper(), ticker['ask'], ticker['bid'])
                except Exception as e:
                    spreads_logger.info("  %s: ошибка получения данных: %s", name.upper(), str(e))
                    continue

            if len(market_data) < 2:
                spreads_logger.info("  Отброшен: данных с менее чем 2 бирж")
                continue

            valid_data = {name: data for name, data in market_data.items() if data['ask'] is not None and data['bid'] is not None}
            if len(valid_data) < 2:
                spreads_logger.info("  Отброшен: валидных данных менее 2")
                continue

            best_buy = min(valid_data.items(), key=lambda x: x[1]['ask'])
            best_sell = max(valid_data.items(), key=lambda x: x[1]['bid'])
            buy_ex, buy_data = best_buy
            sell_ex, sell_data = best_sell

            if buy_ex == sell_ex:
                spreads_logger.info("  Отброшен: лучшая покупка и продажа на одной бирже (%s)", buy_ex.upper())
                continue

            price_diff = (sell_data['bid'] - buy_data['ask']) / buy_data['ask'] * 100
            spreads_logger.info("  Спред найден: покупка %s на %s по %.8f, продажа %s на %s по %.8f, сырой diff %.4f%%", symbol, buy_ex.upper(), buy_data['ask'], symbol, sell_ex.upper(), sell_data['bid'], price_diff)

            spread_key = f"{symbol}_{buy_ex}_{sell_ex}"
            self.spread_history[spread_key].append(current_time)
            self.spread_history[spread_key] = [t for t in self.spread_history[spread_key] if current_time - t < self.settings['min_spread_duration_seconds'] * 2]

            recent_times = [t for t in self.spread_history[spread_key] if current_time - t < self.settings['min_spread_duration_seconds']]
            if len(recent_times) == 0:
                spreads_logger.info("  Отброшен: спред не держится %s сек", self.settings['min_spread_duration_seconds'])
                continue
            spreads_logger.info("  Прошёл фильтр времени жизни (виден в последние %s сек)", self.settings['min_spread_duration_seconds'])

            buy_ob = orderbooks.get(buy_ex)
            sell_ob = orderbooks.get(sell_ex)
            if not buy_ob or not sell_ob:
                spreads_logger.info("  Отброшен: нет orderbook на одной из бирж")
                continue

            liq_buy, _ = self.check_liquidity_and_slippage(buy_ob, 'buy', self.entry_filters['liquidity_threshold'])
            liq_sell, _ = self.check_liquidity_and_slippage(sell_ob, 'sell', self.entry_filters['liquidity_threshold'])
            if not (liq_buy and liq_sell):
                spreads_logger.info("  Отброшен: ликвидность недостаточна (требуется >= $%s)", self.entry_filters['liquidity_threshold'])
                continue
            spreads_logger.info("  Прошёл фильтр ликвидности")

            any_ex = next(iter(self.exchanges.values()))
            atr = self.calculate_atr_percent(any_ex, symbol)
            if atr is None:
                spreads_logger.info("  Отброшен: не удалось рассчитать ATR")
                continue
            if atr >= self.entry_filters['max_atr_percent']:
                spreads_logger.info("  Отброшен: ATR %.3f%% >= %.2f%%", atr, self.entry_filters['max_atr_percent'])
                continue
            spreads_logger.info("  Прошёл фильтр ATR (%.3f%%)", atr)

            _, slip_buy = self.check_liquidity_and_slippage(buy_ob, 'buy', self.entry_filters['slippage_test_amount_usd'])
            _, slip_sell = self.check_liquidity_and_slippage(sell_ob, 'sell', self.entry_filters['slippage_test_amount_usd'])
            max_slip = max(slip_buy or 0, slip_sell or 0)
            if max_slip >= self.entry_filters['max_slippage_percent']:
                spreads_logger.info("  Отброшен: скольжение %.3f%% >= %.2f%%", max_slip, self.entry_filters['max_slippage_percent'])
                continue
            spreads_logger.info("  Прошёл фильтр скольжения (%.3f%%)", max_slip)

            corr = self.calculate_correlation_with_btc(any_ex, symbol)
            if corr is None:
                spreads_logger.info("  Отброшен: не удалось рассчитать корреляцию")
                continue
            if corr < self.entry_filters['min_correlation']:
                spreads_logger.info("  Отброшен: корреляция %.3f < %.2f", corr, self.entry_filters['min_correlation'])
                continue
            spreads_logger.info("  Прошёл фильтр корреляции (%.3f)", corr)

            amount = self.settings['trade_amount']
            net = (amount / buy_data['ask'] * sell_data['bid']) - amount
            net -= amount * (self.settings['buy_fee'] + self.settings['sell_fee']) / 100
            profit_pct = net / amount * 100
            spreads_logger.info("  Расчёт прибыли: сырой diff %.4f%%, после комиссий %.4f%%", price_diff, profit_pct)

            if profit_pct > self.settings['min_profit_after_fees']:
                spreads_logger.info("  *** ДОБАВЛЕН В СПИСОК: прибыль %.4f%% > %.4f%% ***", profit_pct, self.settings['min_profit_after_fees'])
                opp = {
                    'symbol': symbol,
                    'buy_exchange': buy_ex.upper(),
                    'sell_exchange': sell_ex.upper(),
                    'buy_price': buy_data['ask'],
                    'sell_price': sell_data['bid'],
                    'profit_percent': round(profit_pct, 3),
                    'price_diff': round(price_diff, 3),
                    'atr_percent': round(atr, 3),
                    'slippage_percent': round(max_slip, 3),
                    'correlation': round(corr, 3),
                    'timestamp': datetime.now()
                }
                opportunities.append(opp)
                self.opportunities_history.append(opp)
            else:
                spreads_logger.info("  Отброшен: прибыль %.4f%% <= %.4f%%", profit_pct, self.settings['min_profit_after_fees'])

        spreads_logger.info("=== КОНЕЦ СКАНИРОВАНИЯ: найдено %s возможностей ===", len(opportunities))

        opportunities.sort(key=lambda x: x['profit_percent'], reverse=True)
        return opportunities[:5]

    def get_stats_text(self):
        uptime = datetime.now() - self.start_time
        text = f"⏱ Время работы: {str(uptime).split('.')[0]}\n"
        text += f"📊 Найдено возможностей: {len(self.opportunities_history)}\n"
        text += f"🔍 Отслеживается пар: {len(self.all_symbols)}\n"
        if self.opportunities_history:
            profits = [o['profit_percent'] for o in self.opportunities_history]
            text += f"📈 Средняя прибыль: {np.mean(profits):.3f}%\n"
            text += f"🔥 Макс прибыль: {max(profits):.3f}%\n"
        return text or "Статистики пока нет"

    def get_current_filters_text(self):
        f = self.entry_filters
        s = self.settings
        return (
            f"<b>Текущие фильтры:</b>\n\n"
            f"💰 Мин. прибыль: {s['min_profit_after_fees']:.3f}%\n"
            f"📊 Ликвидность: ≥ ${f['liquidity_threshold']:,}\n"
            f"📉 Макс. ATR: {f['max_atr_percent']:.2f}%\n"
            f"↷ Макс. скольжение: {f['max_slippage_percent']:.2f}%\n"
            f"🔗 Мин. корреляция: {f['min_correlation']:.2f}\n"
            f"⏳ Время жизни спреда: ≥ {s['min_spread_duration_seconds']} сек\n"
            f"📈 Мин. 24h объём: ≥ ${s['min_24h_volume']:,}"
        )

scanner = FuturesArbitrageScanner()

async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data['main_chat_id'] = update.message.chat.id
    keyboard = [
        [InlineKeyboardButton("🚀 Запустить сканирование", callback_data='start_scan')],
        [InlineKeyboardButton("⏹ Остановить", callback_data='stop_scan')],
        [InlineKeyboardButton("📊 Статистика", callback_data='stats')],
        [InlineKeyboardButton("🔧 Настройки фильтров", callback_data='settings')],
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)
    await update.message.reply_text(
        "🔥 <b>Сканер спредов</b>\n"
        "Выбери действие:",
        reply_markup=reply_markup,
        parse_mode='HTML'
    )

async def button_handler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()

    if query.data == 'start_scan':
        if scanner.scanning:
            await query.edit_message_text("Сканирование уже запущено!")
            return
        scanner.scanning = True
        await query.edit_message_text("🚀 Сканирование запущено!")
        context.job_queue.run_repeating(send_opportunities, interval=scanner.settings['scan_interval'], first=2, data=query.message.chat_id)

    elif query.data == 'stop_scan':
        scanner.scanning = False
        for job in context.job_queue.jobs():
            job.schedule_removal()
        await query.edit_message_text("⏹ Сканирование остановлено.")

    elif query.data == 'stats':
        await query.edit_message_text(scanner.get_stats_text(), parse_mode='HTML')

    elif query.data == 'settings':
        keyboard = [
            [InlineKeyboardButton("💰 Мин. прибыль (%)", callback_data='input_profit')],
            [InlineKeyboardButton("📊 Ликвидность ($)", callback_data='input_liquidity')],
            [InlineKeyboardButton("📉 Макс. ATR (%)", callback_data='input_atr')],
            [InlineKeyboardButton("↷ Макс. скольжение (%)", callback_data='input_slippage')],
            [InlineKeyboardButton("⏳ Время жизни спреда (сек)", callback_data='input_spread_duration')],
            [InlineKeyboardButton("📈 Мин. 24h объём ($)", callback_data='input_min_volume')],
            [InlineKeyboardButton("🔗 Мин. корреляция", callback_data='input_min_correlation')],
            [InlineKeyboardButton("🔙 Назад", callback_data='back_to_main')],
        ]
        reply_markup = InlineKeyboardMarkup(keyboard)
        await query.edit_message_text(scanner.get_current_filters_text() + "\n\nВыбери параметр для изменения:", reply_markup=reply_markup, parse_mode='HTML')

    elif query.data in ['input_profit', 'input_liquidity', 'input_atr', 'input_slippage', 'input_spread_duration', 'input_min_volume', 'input_min_correlation']:
        context.user_data['setting_param'] = query.data
        param_names = {
            'input_profit': "минимальную прибыль после комиссий (в %, например 0.01 или -0.1)",
            'input_liquidity': "минимальную ликвидность в стакане (в $, например 20000)",
            'input_atr': "максимальный ATR (в %, например 0.5)",
            'input_slippage': "максимальное скольжение (в %, например 0.3)",
            'input_spread_duration': "минимальное время жизни спреда (в секундах, например 30)",
            'input_min_volume': "минимальный суточный объём (в $, например 1000000)",
            'input_min_correlation': "минимальную корреляцию (например 0.75)",
        }
        await query.edit_message_text(
            f"📝 <b>Введи новое значение</b>\n\n"
            f"для {param_names[query.data]}:\n\n"
            f"Просто напиши число и отправь.",
            parse_mode='HTML'
        )

    elif query.data == 'back_to_main':
        keyboard = [
            [InlineKeyboardButton("🚀 Запустить сканирование", callback_data='start_scan')],
            [InlineKeyboardButton("⏹ Остановить", callback_data='stop_scan')],
            [InlineKeyboardButton("📊 Статистика", callback_data='stats')],
            [InlineKeyboardButton("🔧 Настройки фильтров", callback_data='settings')],
        ]
        reply_markup = InlineKeyboardMarkup(keyboard)
        await query.edit_message_text(
            "🔥 <b>Арбитражный сканер ФЬЮЧЕРСОВ</b>\n\n"
            "Выбери действие:",
            reply_markup=reply_markup,
            parse_mode='HTML'
        )

async def handle_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if 'setting_param' not in context.user_data:
        return

    text = update.message.text.strip().replace(',', '.')
    param = context.user_data['setting_param']

    try:
        value = float(text)
    except ValueError:
        await update.message.reply_text("Ошибка: введи корректное число (например 0.01 или -0.1 для прибыли)")
        return

    if param != 'input_profit' and value <= 0:
        await update.message.reply_text("Ошибка: значение должно быть положительным")
        return

    if param == 'input_profit':
        scanner.settings['min_profit_after_fees'] = value
        msg = f"✅ Мин. прибыль: {value:.3f}%"
    elif param == 'input_liquidity':
        scanner.entry_filters['liquidity_threshold'] = int(value)
        msg = f"✅ Ликвидность ≥ ${int(value):,}"
    elif param == 'input_atr':
        scanner.entry_filters['max_atr_percent'] = value
        msg = f"✅ Макс. ATR: {value:.2f}%"
    elif param == 'input_slippage':
        scanner.entry_filters['max_slippage_percent'] = value
        msg = f"✅ Макс. скольжение: {value:.2f}%"
    elif param == 'input_spread_duration':
        scanner.settings['min_spread_duration_seconds'] = int(value)
        msg = f"✅ Время жизни спреда ≥ {int(value)} сек"
    elif param == 'input_min_volume':
        scanner.settings['min_24h_volume'] = int(value)
        msg = f"✅ Мин. 24h объём ≥ ${int(value):,}"
    elif param == 'input_min_correlation':
        scanner.entry_filters['min_correlation'] = value
        msg = f"✅ Мин. корреляция: {value:.2f}"

    keyboard = [
        [InlineKeyboardButton("💰 Мин. прибыль (%)", callback_data='input_profit')],
        [InlineKeyboardButton("📊 Ликвидность ($)", callback_data='input_liquidity')],
        [InlineKeyboardButton("📉 Макс. ATR (%)", callback_data='input_atr')],
        [InlineKeyboardButton("↷ Макс. скольжение (%)", callback_data='input_slippage')],
        [InlineKeyboardButton("⏳ Время жизни спреда (сек)", callback_data='input_spread_duration')],
        [InlineKeyboardButton("📈 Мин. 24h объём ($)", callback_data='input_min_volume')],
        [InlineKeyboardButton("🔗 Мин. корреляция", callback_data='input_min_correlation')],
        [InlineKeyboardButton("🔙 Назад", callback_data='back_to_main')],
    ]
    reply_markup = InlineKeyboardMarkup(keyboard)
    await update.message.reply_text(
        msg + "\n\n" + scanner.get_current_filters_text() + "\n\nВыбери следующий параметр:",
        reply_markup=reply_markup,
        parse_mode='HTML'
    )

async def send_opportunities(context: ContextTypes.DEFAULT_TYPE):
    if not scanner.scanning:
        return
    chat_id = context.job.data

    loop = asyncio.get_running_loop()
    opps = await loop.run_in_executor(scanner.executor, scanner.scan_quick_opportunities)

    logger.info("Сканирование завершено: найдено %s возможностей", len(opps))

    if not opps:
        logger.info("  - Нет возможностей для отправки")
        return

    text = "🎯 <b>Новый спред!</b>\n\n"
    for opp in opps:
        text += f"📈 <b>{opp['symbol']}</b>\n"
        text += f"Long: <code>{opp['buy_exchange']}</code> по {opp['buy_price']}\n"
        text += f"Short: <code>{opp['sell_exchange']}</code> по {opp['sell_price']}\n"
        text += f"💰 Прибыль: <b>{opp['profit_percent']}%</b>\n"
        text += f"ATR: {opp['atr_percent']}%, Slip: {opp['slippage_percent']}%, Corr: {opp['correlation']}\n"
        text += f"⏰ {opp['timestamp'].strftime('%H:%M:%S')}\n\n"

    await context.bot.send_message(chat_id=chat_id, text=text, parse_mode='HTML')

async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE):
    logger.error("Необработанная ошибка:", exc_info=context.error)

async def main():
    app = Application.builder().token(settings.telegram_token).read_timeout(60).write_timeout(60).connect_timeout(60).pool_timeout(60).build()
    app.add_handler(CommandHandler("start", start))
    app.add_handler(CallbackQueryHandler(button_handler))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_message))
    app.add_error_handler(error_handler)

    await app.initialize()
    await app.start()
    await app.updater.start_polling(drop_pending_updates=True)

    print("Бот запущен и готов! Ожидаю команды /start в Телеграме.")
    await asyncio.Event().wait()

if __name__ == '__main__':
    if platform.system() == "Windows":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    asyncio.run(main())
