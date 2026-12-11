"""Frozen full-universe configuration, startup eligibility and relay grouping."""
import hashlib
from pathlib import Path
import unittest
from unittest.mock import patch

from collectors.depth_relay import Publisher
from collectors.ticker_ws import chunks, load_symbols
from tests import test_dual_trade as fixtures
from v9711_live import config as cfg
from v9711_live.dual_signal import DualSignal
from v9711_live.execution.dual_trade import DualTrade
from v9711_live.execution.ws_market import DualMarket


ROOT = Path(__file__).resolve().parents[1]
FULL_LIST = ROOT/'config'/'symbols.txt'


class FullSymbolUniverseTests(unittest.TestCase):
    def test_full_snapshot_is_utf8_unique_sorted_and_matches_replay_universe(self):
        raw = FULL_LIST.read_bytes()
        self.assertFalse(raw.startswith(b'\xef\xbb\xbf'))
        lines = [s.strip() for s in raw.decode('utf-8').splitlines()
                 if s.strip() and not s.lstrip().startswith('#')]
        self.assertEqual(len(lines), 776)
        self.assertEqual(lines, sorted(set(lines)))
        self.assertTrue(all(s.endswith('USDT') and s == s.upper() for s in lines))
        self.assertTrue(any(not s.isascii() for s in lines))
        self.assertEqual(hashlib.sha256(('\n'.join(lines)+'\n').encode('utf-8')).hexdigest(),
                         'a24c6c984ada4cc7461c579a58884600c2ad5bfdda1af0a2451110f0709b51d3')
        self.assertEqual(load_symbols(FULL_LIST), lines)

    def test_signal_trade_load_full_list_without_subscribing_every_symbol_at_startup(self):
        h = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        h.setUp()
        self.addCleanup(h.doCleanups)
        # All state/ledger/account paths stay in the fixture's temporary folder;
        # only the immutable symbols file comes from the actual configuration.
        with patch.object(cfg, 'SYMBOLS_FILE', FULL_LIST):
            signal = DualSignal()
            trade = DualTrade(enabled=False, nonblocking_io=False)
            self.addCleanup(trade.shutdown_io)
        expected = load_symbols(FULL_LIST)
        self.assertEqual(tuple(expected), signal.symbols)
        self.assertEqual(set(expected), set(trade.market.symbols))
        for feed in trade.market.quote_feeds:
            self.assertEqual(feed._subscription_symbols, frozenset())

    def test_full_list_depth_and_bookticker_ipc_use_the_same_wire_group_map(self):
        symbols = load_symbols(FULL_LIST)
        groups = list(chunks(symbols, 50))
        market = DualMarket(symbols, ROOT/'var'/'unused-full-universe-test.json',
            book_source='relay', relay_options=dict(host='127.0.0.1', port=0,
                secret=b'offline-full-symbol-list-test-key!!', shards=2))
        publisher = Publisher(groups, shards=2)
        self.assertEqual([len(g) for g in groups], [50]*15+[26])
        self.assertEqual(publisher._relay_symbol_group, market.book.group_for)
        for book_size in (13, 135):
            with self.subTest(book_size=book_size):
                publisher.configure_bookticker_groups(list(chunks(symbols, book_size)))
                self.assertEqual(set(publisher._bookticker_symbol_group), set(symbols))
                for symbol in symbols:
                    ipc_group = publisher._bookticker_symbol_group[symbol]
                    self.assertIn(symbol, publisher._bookticker_groups[ipc_group-1])
                    self.assertEqual(publisher._relay_symbol_group[symbol], market.book.group_for[symbol])


if __name__ == '__main__':
    unittest.main()
