"""StreamForge - A Python library for building flexible data transformation pipelines."""

from .pipeline import Pipeline, ExecutionMode, RetryConfig
from .transforms import map_transform, filter_transform, reduce_transform
from .exceptions import StreamForgeError, PipelineError, TransformError, RetryExhaustedError

__version__ = "0.1.0"
__author__ = "StreamForge Team"
__email__ = "team@streamforge.dev"

__all__ = [
    "Pipeline",
    "ExecutionMode", 
    "RetryConfig",
    "map_transform",
    "filter_transform", 
    "reduce_transform",
    "StreamForgeError",
    "PipelineError",
    "TransformError",
    "RetryExhaustedError",
]
