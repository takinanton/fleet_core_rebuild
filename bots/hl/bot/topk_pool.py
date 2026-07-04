""
from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import List, Optional

import numpy as np

log = logging.getLogger(__name__)

class TopKPool:
    def __init__(self, path: str, pct: float = 70.0, min_pool: int = 30,
                 pool_max: int = 500_000):
        self.path = Path(path)
        self.pct = float(pct)
        self.min_pool = int(min_pool)
        self.pool_max = int(pool_max)
        self._scores: List[float] = []
        self._load()

    def _load(self) -> None:
        try:
            if self.path.exists():
                with open(self.path) as f:
                    data = json.load(f)
                self._scores = [float(x) for x in data.get("scores", [])
                                if x is not None and np.isfinite(float(x))]
        except Exception as e:
            log.warning("TopKPool load failed (%s) — starting empty: %s", self.path, e)
            self._scores = []

    def _persist(self) -> None:
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.path.with_suffix(self.path.suffix + ".tmp")
            with open(tmp, "w") as f:
                json.dump({"scores": self._scores, "pct": self.pct}, f)
            os.replace(tmp, self.path)
        except Exception as e:
            log.warning("TopKPool persist failed (%s): %s", self.path, e)

    def threshold(self) -> Optional[float]:
        ""
        n = len(self._scores)
        if n < self.min_pool:
            return None
        arr = np.asarray(self._scores, dtype=float)
        arr = arr[np.isfinite(arr)]
        if arr.size == 0:
            return None
        return float(np.percentile(arr, self.pct))

    def filter_and_update(self, signals: list) -> list:
        ""
        prior_thr = self.threshold()
        prior_n = len(self._scores)

        def _score(s) -> float:
            try:
                v = float(getattr(s, "f1_dist", float("nan")))
                return v if np.isfinite(v) else -1e9
            except Exception:
                return -1e9

        accepted = []
        new_scores = []
        for s in signals:
            sc = _score(s)
            new_scores.append(sc)
            if prior_thr is None or sc >= prior_thr:
                accepted.append(s)

        if new_scores:
            self._scores.extend(new_scores)
            if len(self._scores) > self.pool_max:
                self._scores = self._scores[-self.pool_max:]
            self._persist()

        accepted.sort(key=lambda s: (-_score(s), getattr(s, "coin", "")))
        if signals:
            log.info(
                "US29 TOPK gate: %d/%d accepted (pct=%.0f prior_pool=%d thr=%s)",
                len(accepted), len(signals), self.pct, prior_n,
                ("None(bootstrap)" if prior_thr is None else f"{prior_thr:.4f}"),
            )
        return accepted
