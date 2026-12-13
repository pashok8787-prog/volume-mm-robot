from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from pydantic import ValidationError

from volume_mm_robot.brokers import PaperBroker
from volume_mm_robot.config import AppConfig, StrategyConfig
from volume_mm_robot.detector import VolumeDetector
from volume_mm_robot.engine import MarketMakingRobot
from volume_mm_robot.journal import Journal
from volume_mm_robot.models import FlowSignal, MarketRules, OrderBook, Position


class ConfigSpreadTest(unittest.TestCase):
    def test_strict_spread_bounds(self) -> None:
        self.assertEqual(StrategyConfig().min_spread_bps, 50)
        for floor, ceiling in ((50, 50), (100, 50), (-1, 200), (0, float("inf"))):
            with self.subTest(floor=floor, ceiling=ceiling), self.assertRaises(ValidationError):
                StrategyConfig(min_spread_bps=floor, max_spread_bps=ceiling)


class StrategySpreadTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.journal = Journal(Path(temp.name), "spread", record_raw=False)
        self.addCleanup(self.journal.close)
        self.robot = MarketMakingRobot(
            AppConfig(),
            MarketRules(0.01, 0.001, 5),
            self.journal,
            lambda fill, order, position: PaperBroker(fill, order, 1.0, lambda: position.quantity),
        )
        self.timestamp = 10_000

    async def observe(self, bid: float, ask: float) -> None:
        self.timestamp += 1_000
        book = OrderBook("ASTERUSDT", self.timestamp, ((bid, 10),), ((ask, 10),))
        signal = FlowSignal(self.timestamp, True, "ok", 4_000, 4_000, 100, 40, 0.5, 0, 0, 20)
        with patch.object(VolumeDetector, "evaluate", return_value=signal):
            await self.robot.handle(book)

    def signal_events(self) -> list[dict[str, object]]:
        lines = self.journal.events_path.read_text(encoding="utf-8").splitlines()
        return [event for line in lines if (event := json.loads(line)).get("type") == "signal"]

    async def test_below_and_at_floor_do_not_count_or_open_entries(self) -> None:
        await self.observe(99.76, 100.24)  # 48 bps
        await self.observe(99.75, 100.25)  # exactly 50 bps
        self.assertEqual(self.robot.stats.signals, 0)
        self.assertFalse(self.robot.broker.orders)
        self.assertEqual(self.robot.stats.last_reason, "spread_too_narrow")
        self.assertEqual(len(self.signal_events()), 1)
        self.assertIs(self.signal_events()[0]["active"], False)

    async def test_above_floor_is_active_and_narrowing_cancels_entries(self) -> None:
        await self.observe(99.74, 100.26)  # 52 bps
        self.assertEqual(self.robot.stats.signals, 1)
        self.assertTrue(self.robot.broker.orders)
        await self.observe(99.75, 100.25)
        self.assertFalse(self.robot.broker.orders)
        self.assertEqual([e["active"] for e in self.signal_events()], [True, False])
        self.assertEqual(self.signal_events()[-1]["book_spread_bps"], 50)

    async def test_upper_limit_is_still_enforced(self) -> None:
        await self.observe(98.74, 101.26)  # 252 bps
        self.assertEqual(self.robot.stats.last_reason, "spread_filter")
        self.assertEqual(self.robot.stats.signals, 0)
        self.assertFalse(self.robot.broker.orders)

    async def test_narrow_book_does_not_block_protective_exit(self) -> None:
        position = Position(quantity=0.2, average_price=102, opened_at_ms=10_000)
        self.robot.position = position
        self.robot.broker = PaperBroker(
            self.robot._on_fill, self.robot._on_order, 1.0, lambda: position.quantity
        )
        await self.observe(99.99, 100.01)
        self.assertEqual(position.quantity, 0)
        self.assertEqual(self.robot.stats.signals, 0)
