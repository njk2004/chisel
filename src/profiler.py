from collections import defaultdict
import math


class LayoutProfiler:
    _shared_instance = None

    def __init__(self, decay_factor: float = 0.9):
        self.column_scores = {}
        self.range_scores = defaultdict(lambda: defaultdict(float))
        self.decay_factor = decay_factor

    @classmethod
    def get_shared_instance(cls, decay_factor: float = 0.9):
        if cls._shared_instance is None:
            cls._shared_instance = cls(decay_factor=decay_factor)
        return cls._shared_instance

    def record_query_access(
        self,
        columns_filtered: list,
        row_ranges_touched: dict = None,
        predicate_selectivity: dict = None
    ):
        """Records column and row-range access from query predicates.
        
        Args:
            columns_filtered: List of column names filtered in the query
            row_ranges_touched: Dict mapping column -> list of range keys touched
                              Range key format: "partition=value" or "row_group=id" or "min=X,max=Y"
            predicate_selectivity: Dict mapping column -> selectivity (0.0-1.0) for the predicate
        """
        for col in columns_filtered:
            self.column_scores[col] = self.column_scores.get(col, 0.0) + 1.0

        if row_ranges_touched:
            for col, ranges in row_ranges_touched.items():
                for range_key in ranges:
                    weight = 1.0
                    if predicate_selectivity and col in predicate_selectivity:
                        weight = predicate_selectivity[col]
                    self.range_scores[col][range_key] += weight

    def apply_decay(self):
        """Decays older access patterns so layout quality tracks workload drift."""
        for col in self.column_scores:
            self.column_scores[col] *= self.decay_factor

        for col in self.range_scores:
            for range_key in self.range_scores[col]:
                self.range_scores[col][range_key] *= self.decay_factor

    def get_confidence(self, column: str) -> float:
        total = sum(self.column_scores.values())
        if total <= 0:
            return 0.0
        return self.column_scores.get(column, 0.0) / total

    def get_range_confidence(self, column: str, range_key: str) -> float:
        """Returns confidence score for a specific row range within a column."""
        col_total = sum(self.range_scores[column].values())
        if col_total <= 0:
            return 0.0
        return self.range_scores[column].get(range_key, 0.0) / col_total

    def should_compact(self, column: str, min_confidence: float = 0.15, min_score: float = 1.0) -> bool:
        score = self.column_scores.get(column, 0.0)
        return score >= min_score and self.get_confidence(column) >= min_confidence

    def should_cluster(self, column: str, min_confidence: float = 0.20, min_score: float = 2.0) -> bool:
        score = self.column_scores.get(column, 0.0)
        return score >= min_score and self.get_confidence(column) >= min_confidence

    def get_hottest_column(self) -> str:
        if not self.column_scores:
            return None
        return max(self.column_scores, key=self.column_scores.get)

    def get_hottest_range(self, column: str) -> str:
        """Returns the range_key with highest access score for a column."""
        ranges = self.range_scores.get(column, {})
        if not ranges:
            return None
        return max(ranges, key=ranges.get)

    def get_column_score(self, column: str) -> float:
        return self.column_scores.get(column, 0.0)

    def get_range_score(self, column: str, range_key: str) -> float:
        return self.range_scores[column].get(range_key, 0.0)

    def get_all_range_scores(self, column: str) -> dict:
        return dict(self.range_scores.get(column, {}))

    def get_all_columns(self) -> list:
        return list(self.column_scores.keys())