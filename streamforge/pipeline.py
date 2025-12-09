import asyncio
from typing import Any, List, Callable, Optional, Union, AsyncGenerator, Generator
from .exceptions import PipelineError, TransformationError, RetryExhaustedError


class Pipeline:
    """A flexible data transformation pipeline with sync/async support."""
    
    def __init__(self, retry_attempts: int = 3, retry_delay: float = 1.0):
        self.transforms: List[Callable] = []
        self.retry_attempts = retry_attempts
        self.retry_delay = retry_delay
        self._is_async = False
    
    def add_transform(self, transform: Callable) -> 'Pipeline':
        """Add a transformation to the pipeline."""
        self.transforms.append(transform)
        if asyncio.iscoroutinefunction(transform):
            self._is_async = True
        return self
    
    def __rshift__(self, transform: Callable) -> 'Pipeline':
        """Allow chaining with >> operator."""
        return self.add_transform(transform)
    
    def process(self, data: Any) -> Any:
        """Process data through the pipeline synchronously."""
        if self._is_async:
            raise PipelineError("Pipeline contains async transforms, use process_async instead")
        
        result = data
        for i, transform in enumerate(self.transforms):
            result = self._execute_with_retry(transform, result, i)
        return result
    
    async def process_async(self, data: Any) -> Any:
        """Process data through the pipeline asynchronously."""
        result = data
        for i, transform in enumerate(self.transforms):
            if asyncio.iscoroutinefunction(transform):
                result = await self._execute_async_with_retry(transform, result, i)
            else:
                result = self._execute_with_retry(transform, result, i)
        return result
    
    def stream(self, data_stream) -> Generator[Any, None, None]:
        """Process a stream of data synchronously."""
        if self._is_async:
            raise PipelineError("Pipeline contains async transforms, use stream_async instead")
        
        for item in data_stream:
            try:
                yield self.process(item)
            except Exception as e:
                # Log error and continue with next item
                print(f"Error processing item: {e}")
                continue
    
    async def stream_async(self, data_stream) -> AsyncGenerator[Any, None]:
        """Process a stream of data asynchronously."""
        async for item in data_stream:
            try:
                result = await self.process_async(item)
                yield result
            except Exception as e:
                # Log error and continue with next item
                print(f"Error processing item: {e}")
                continue
    
    def _execute_with_retry(self, transform: Callable, data: Any, step: int) -> Any:
        """Execute a transform with retry logic."""
        for attempt in range(self.retry_attempts + 1):
            try:
                return transform(data)
            except Exception as e:
                if attempt == self.retry_attempts:
                    raise RetryExhaustedError(
                        f"Transform at step {step} failed after {self.retry_attempts} retries: {e}"
                    )
                print(f"Attempt {attempt + 1} failed for step {step}: {e}")
                # Only sleep if not the last attempt
                if attempt < self.retry_attempts:
                    import time
                    time.sleep(self.retry_delay)
    
    async def _execute_async_with_retry(self, transform: Callable, data: Any, step: int) -> Any:
        """Execute an async transform with retry logic."""
        for attempt in range(self.retry_attempts + 1):
            try:
                return await transform(data)
            except Exception as e:
                if attempt == self.retry_attempts:
                    raise RetryExhaustedError(
                        f"Async transform at step {step} failed after {self.retry_attempts} retries: {e}"
                    )
                print(f"Async attempt {attempt + 1} failed for step {step}: {e}")
                # Only sleep if not the last attempt
                if attempt < self.retry_attempts:
                    await asyncio.sleep(self.retry_delay)
