"""Core pipeline implementation for StreamForge."""

import asyncio
import logging
from typing import Any, Callable, Iterable, List, Optional, TypeVar, Union

from .config import RetryConfig
from .exceptions import RetryExhaustedError, TransformError
from .transforms import Transform, AsyncTransform

T = TypeVar('T')
U = TypeVar('U')

logger = logging.getLogger(__name__)


class Pipeline:
    """Synchronous data processing pipeline with chainable transformations."""
    
    def __init__(self, retry_config: Optional[RetryConfig] = None):
        self.transforms: List[Transform] = []
        self.retry_config = retry_config or RetryConfig()
    
    def add(self, transform: Transform) -> 'Pipeline':
        """Add a transformation to the pipeline."""
        self.transforms.append(transform)
        return self
    
    def process(self, data: Iterable[T]) -> List[Any]:
        """Process data through the pipeline."""
        current_data = list(data)
        
        for transform in self.transforms:
            try:
                current_data = self._apply_transform_with_retry(transform, current_data)
            except RetryExhaustedError as e:
                logger.error(f"Transform failed after retries: {e}")
                # Continue with remaining data, filtering out failed items
                continue
        
        return current_data
    
    def _apply_transform_with_retry(self, transform: Transform, data: List[Any]) -> List[Any]:
        """Apply transform with retry logic."""
        result = []
        
        for item in data:
            for attempt in range(self.retry_config.max_retries + 1):
                try:
                    transformed = transform.apply(item)
                    if transformed is not None:  # Allow filtering via None return
                        result.append(transformed)
                    break
                except Exception as e:
                    if attempt == self.retry_config.max_retries:
                        logger.error(f"Item {item} failed after {attempt + 1} attempts: {e}")
                        # Skip this item instead of failing entire pipeline
                        break
                    else:
                        logger.warning(f"Attempt {attempt + 1} failed for item {item}: {e}")
                        if self.retry_config.delay > 0:
                            import time
                            time.sleep(self.retry_config.delay)
        
        return result


class AsyncPipeline:
    """Asynchronous data processing pipeline with chainable transformations."""
    
    def __init__(self, retry_config: Optional[RetryConfig] = None):
        self.transforms: List[AsyncTransform] = []
        self.retry_config = retry_config or RetryConfig()
    
    def add(self, transform: AsyncTransform) -> 'AsyncPipeline':
        """Add an async transformation to the pipeline."""
        self.transforms.append(transform)
        return self
    
    async def process(self, data: Iterable[T]) -> List[Any]:
        """Process data through the async pipeline."""
        current_data = list(data)
        
        for transform in self.transforms:
            try:
                current_data = await self._apply_transform_with_retry(transform, current_data)
            except RetryExhaustedError as e:
                logger.error(f"Async transform failed after retries: {e}")
                continue
        
        return current_data
    
    async def _apply_transform_with_retry(self, transform: AsyncTransform, data: List[Any]) -> List[Any]:
        """Apply async transform with retry logic."""
        result = []
        
        for item in data:
            for attempt in range(self.retry_config.max_retries + 1):
                try:
                    transformed = await transform.apply(item)
                    if transformed is not None:
                        result.append(transformed)
                    break
                except Exception as e:
                    if attempt == self.retry_config.max_retries:
                        logger.error(f"Async item {item} failed after {attempt + 1} attempts: {e}")
                        break
                    else:
                        logger.warning(f"Async attempt {attempt + 1} failed for item {item}: {e}")
                        if self.retry_config.delay > 0:
                            await asyncio.sleep(self.retry_config.delay)
        
        return result