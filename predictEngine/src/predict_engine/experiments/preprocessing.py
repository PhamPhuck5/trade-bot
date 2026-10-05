from __future__ import annotations

from typing import Any

import numpy as np
from numpy.typing import NDArray
from sklearn.base import BaseEstimator, TransformerMixin  # type: ignore[import-untyped]
from sklearn.pipeline import Pipeline  # type: ignore[import-untyped]

from predict_engine.experiments.contracts import ExperimentError, ModelInputContract


def input_matrix(X: Any, columns: tuple[str, ...]) -> NDArray[np.float64]:
    if hasattr(X, "column_names"):
        if not set(columns).issubset(X.column_names):
            raise ExperimentError("MODEL_INPUT_IMPLEMENTATION_UNAVAILABLE")
        matrix = np.column_stack(
            [
                np.asarray(X[name].to_numpy(zero_copy_only=False), dtype=np.float64)
                for name in columns
            ]
        )
    else:
        matrix = np.asarray(X, dtype=np.float64)
    if matrix.ndim != 2 or matrix.shape[1] != len(columns) or np.any(np.isinf(matrix)):
        raise ExperimentError("MODEL_INPUT_CONTRACT_VIOLATION")
    return matrix


class ContractPreprocessor(TransformerMixin, BaseEstimator):  # type: ignore[misc]
    def __init__(self, contract: ModelInputContract, allow_empty: bool = False) -> None:
        self.contract = contract
        self.allow_empty = allow_empty

    def fit(self, X: Any, y: Any = None, sample_weight: Any = None) -> ContractPreprocessor:
        matrix = input_matrix(X, self.contract.predictor_columns)
        retained, medians = [], []
        for index in range(matrix.shape[1]):
            observed = matrix[np.isfinite(matrix[:, index]), index]
            if not observed.size or observed.min() == observed.max():
                continue
            retained.append(index)
            medians.append(float(np.median(observed)))
        if not retained and not self.allow_empty:
            raise ExperimentError("INSUFFICIENT_TRAIN_SUPPORT")
        self.indices_ = np.asarray(retained, dtype=np.int64)
        self.medians_ = np.asarray(medians, dtype=np.float64)
        self.output_columns_ = tuple(self.contract.predictor_columns[i] for i in retained)
        self.dropped_columns_ = tuple(
            name for i, name in enumerate(self.contract.predictor_columns) if i not in retained
        )
        matrix = matrix[:, self.indices_]
        imputed = np.where(np.isnan(matrix), self.medians_, matrix)
        masks = np.asarray([name.startswith("m__") for name in self.output_columns_], dtype=bool)
        self.means_ = np.where(masks, 0.0, imputed.mean(axis=0))
        scale = imputed.std(axis=0)
        self.scales_ = np.where(masks | (scale == 0), 1.0, scale)
        self.n_features_in_ = len(self.contract.predictor_columns)
        return self

    def transform(self, X: Any) -> NDArray[np.float64]:
        if not hasattr(self, "indices_"):
            raise ExperimentError("MODEL_INPUT_CONTRACT_VIOLATION")
        matrix = input_matrix(X, self.contract.predictor_columns)[:, self.indices_]
        return np.asarray(
            (np.where(np.isnan(matrix), self.medians_, matrix) - self.means_) / self.scales_,
            dtype=np.float64,
        )

    def get_feature_names_out(self, input_features: Any = None) -> NDArray[np.str_]:
        return np.asarray(self.output_columns_, dtype=np.str_)


def make_pipeline(contract: ModelInputContract, estimator: Any, allow_empty: bool = False) -> Any:
    return Pipeline(
        [("preprocessing", ContractPreprocessor(contract, allow_empty)), ("estimator", estimator)]
    )
