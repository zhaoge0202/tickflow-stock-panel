"""向扩展提供有界的只读分钟能力，取数仍由宿主标准分钟服务负责。"""
from __future__ import annotations

import re
from collections.abc import Callable
from datetime import date

from app.extensions.contracts import MinuteSnapshot
from app.market_time import cn_today
from app.services import kline_sync, minute_adjust, preferences
from app.services.shared_work import SharedWork

_reads = SharedWork(
    "extensions.minute.read", max_pending=8, max_entries=32,
    max_bytes=8 * 1024 * 1024, size_of=lambda snapshot: snapshot.frame.estimated_size(),
)


class ExtensionMinuteReader:
    def __init__(self, repository, capabilities: Callable) -> None:
        self._repo = repository
        self._capabilities = capabilities

    def read_minute(self, symbol: str, trade_date: date) -> MinuteSnapshot:
        symbol = symbol.strip().upper()
        if not re.fullmatch(r"\d{6}\.(?:SH|SZ|BJ)", symbol):
            raise ValueError("分钟能力需要完整的 A 股、ETF 或指数代码")
        if type(trade_date) is not date or trade_date > cn_today():
            raise ValueError("分钟能力需要有效的非未来交易日")
        asset_type = self._repo.resolve_asset_type(symbol)
        if asset_type not in {"stock", "etf", "index"}:
            raise ValueError("分钟能力仅支持股票、ETF 和指数")
        capset = self._capabilities()
        source = preferences.data_source_stamp()
        raw_basis = minute_adjust.minute_basis_is_raw(self._repo.store.data_dir)

        def fetch() -> MinuteSnapshot:
            frame = kline_sync.fetch_minute_single(
                symbol, trade_date, asset_type, capset=capset, raw_basis=raw_basis,
            )
            if source != preferences.data_source_stamp():
                raise RuntimeError("分钟数据源已变化，请重新加载")
            if frame.is_empty():
                raise RuntimeError("当前分钟数据源没有返回有效数据")
            return MinuteSnapshot(asset_type=asset_type, frame=frame)

        # 多标签页和重复计算共享同一快照；键包含源、权限、资产、日期和价格基准。
        return _reads.run((source, capset, symbol, trade_date, asset_type, raw_basis), fetch, ttl_s=30)
