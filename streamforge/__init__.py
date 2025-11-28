"""StreamForge - A Python library for building flexible data transformation pipelines."""

from .pipeline import Pipeline, AsyncPipeline
from .transforms import Transform, AsyncTransform
from .config import RetryConfig
from .exceptions import StreamForgeError, TransformError, RetryExhaustedError

__version__ = "0.1.0"
__author__ = "StreamForge Team"
__email__ = "team@streamforge.dev"

__all__ = [
    "Pipeline",
    "AsyncPipeline", 
    "Transform",
    "AsyncTransform",
    "RetryConfig",
    "StreamForgeError",
    "TransformError",
    "RetryExhaustedError",
]