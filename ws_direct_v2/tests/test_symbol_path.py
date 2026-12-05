"""Per-symbol comparisons avoid unrelated maintenance but preserve state wakes."""
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from tests import test_dual_rotation as rotations
from tests import test_dual_trade as fixtures
from v9711_live import config as cfg
from v9711_live.contracts import atomic_write_json
from v9711_live.execution.quote_queue import QuoteQueue


class PolicyPathTests(unittest.TestCase):
    def test_unchanged_policy_does_not_take_queue_mutex_but_changes_still_do(self):
        queue = QuoteQueue()
        templates = {'XUSDT':dict(limit_price=1.)}
        queue.set_policy(templates, {'XUSDT'})
        original = queue.mutex
        entered = []
        class Lock:
            def __enter__(self):
                entered.append(True)
                return original.__enter__()
            def __exit__(self, *args):
                return original.__exit__(*args)
        queue.mutex = Lock()
        queue.set_policy(templates, {'XUSDT'})
        self.assertEqual(entered, [])
        queue.set_policy(templates, {'YUSDT'})
        queue.set_policy({'XUSDT':dict(limit_price=2.)}, {'YUSDT'})
        self.assertEqual(len(entered), 2)
        self.assertEqual(queue._watched, {'YUSDT'})
        self.assertGreater(queue._thresholds['XUSDT'], 2.)


class SymbolAdmissionTests(unittest.TestCase):
    def setUp(self):
        self.h = fixtures.DualTradeTests('test_same_symbol_pair_is_one_batch_with_two_recoverable_identities')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.trade = self.h.trade
        self.trade._load_dual_signal(self.h.case.now)

    def test_vacancy_rejects_distance_before_valuation_then_admits_at_original_boundary(self):
        quote = dict(selected=1.02,tick=1.02,bid0=None,timing={})
        with patch.object(self.trade.market,'admission_quote',return_value=quote), \
             patch.object(self.trade,'_dual_prices',side_effect=AssertionError('distance already fails')):
            self.assertFalse(self.trade._admit_symbol('N0USDT',None,self.h.case.now))
        self.assertEqual(self.trade._dual_rotation_last['reason'],'fill_vacancies_first')
        self.assertEqual(self.h.batches, [])
        self.h.event('N0USDT',1.0185)
        self.assertEqual(len(self.h.batches), 1)
        self.assertEqual(len(self.h.batches[0]), 2)

    def test_policy_reuses_owned_set_and_follow_key_until_their_inputs_change(self):
        self.h.event('N0USDT',1.01)
        self.trade._load_dual_signal(self.h.case.now)
        watched = self.trade._dual_policy_watched
        with patch('v9711_live.execution.dual_trade.sorted',
                   side_effect=AssertionError('same follow publication'),create=True):
            for _ in range(10):
                self.trade._load_dual_signal(self.h.case.now)
                self.assertIs(self.trade._dual_policy_watched, watched)
        self.assertEqual(watched, {'N0USDT'})
        for cid,row in list(self.trade.tracked.items()):
            result = dict(self.h.orders[cid],status='CANCELED')
            self.h.orders[cid] = result
            self.trade._entry_result(cid,result)
        self.trade._load_dual_signal(self.h.case.now)
        self.assertEqual(self.trade._dual_policy_watched, set())
        self.assertEqual(self.trade.market.events._watched, set())

    def test_query_housekeeping_runs_after_results_or_in_maintenance(self):
        self.h.event('N0USDT',1.01)
        network = SimpleNamespace(drain=Mock(return_value=0),_query_keys={'outstanding'},
                                  _valid_query_keys=frozenset(),prune_queries=Mock())
        with patch.object(self.trade,'_network_io',network):
            self.trade._maintenance_mark = None
            for _ in range(10):
                self.assertEqual(self.trade._drain_network(), 0)
            network.prune_queries.assert_not_called()
            self.trade._maintenance_mark = 1
            self.trade._drain_network()
            self.assertEqual(network.prune_queries.call_count, 1)
            self.trade._maintenance_mark = None
            network.drain.return_value = 1
            self.assertEqual(self.trade._drain_network(), 1)
            self.assertEqual(network.prune_queries.call_count, 2)
            network.drain.return_value = 0
            network._valid_query_keys = None  # Newly submitted query requires immediate pruning.
            self.trade._drain_network()
            self.assertEqual(network.prune_queries.call_count, 3)
            valid = network.prune_queries.call_args.args[0]
            for row in self.trade.tracked.values():
                self.assertIn(('query','get_order_by_client_order_id',row['symbol'],row['client_order_id']), valid)


class RotationWakeTests(unittest.TestCase):
    def setUp(self):
        self.h = rotations.DualRotationTests('test_pair_uses_new_anchor_instead_of_deeper_base_gap')
        self.h.setUp()
        self.addCleanup(self.h.doCleanups)
        self.pending = self.h.reserve()
        self.trade = self.h.trade

    def test_unrelated_incumbent_does_not_retry_pending_challenger(self):
        with patch.object(self.trade,'_continue_dual_rotation') as retry:
            self.h.h.event('N1USDT',1.017)
        retry.assert_not_called()
        self.assertIsNotNone(self.h.pending())

    def test_challenger_quote_retries_and_sends_exact_pair_once(self):
        with patch.object(self.trade,'_continue_dual_rotation',wraps=self.trade._continue_dual_rotation) as retry:
            self.h.h.event('N8USDT',1.015)
        retry.assert_called_once()
        self.assertEqual(len(self.h.h.batches), 9)
        self.assertEqual({r['symbol'] for r in self.h.h.batches[-1]}, {'N8USDT'})
        self.assertIsNone(self.h.pending())

    def test_exact_callback_still_wakes_pending_challenger_on_an_unrelated_quote(self):
        with patch.object(self.trade,'_drain_network',return_value=1), \
             patch.object(self.trade,'_continue_dual_rotation') as retry:
            self.h.h.event('N1USDT',1.017)
        retry.assert_called_once()

    def test_victim_quote_and_maintenance_keep_their_independent_wakes(self):
        with patch.object(self.trade,'_continue_dual_rotation') as retry:
            self.h.h.event(self.pending['victim'],1.017)
        retry.assert_called_once()
        with patch.object(self.trade,'_continue_dual_rotation') as retry:
            self.trade.step(now=self.h.h.case.now)
        retry.assert_called_once()

    def test_changed_signal_wakes_and_clears_pending_even_on_unrelated_coin(self):
        self.h.h.payload['signal_ready'] = False
        atomic_write_json(cfg.DESIRED_FILE,self.h.h.payload)
        with patch.object(self.trade,'_continue_dual_rotation',wraps=self.trade._continue_dual_rotation) as retry:
            self.h.h.event('N1USDT',1.017)
        retry.assert_called_once()
        self.assertIsNone(self.h.pending())

