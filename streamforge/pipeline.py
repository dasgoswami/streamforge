import asyncio
from typing import Any, List, Callable, Optional, Union, AsyncGenerator, Generator
from .exceptions import PipelineError, TransformError


class Pipeline:
    """A flexible data transformation pipeline with async support."""
    
    def __init__(self):
        self.transforms: List[Callable] = []
        self.error_handlers: List[Callable] = []
        self.retry_count = 3
        self.retry_delay = 0.1
    
    def add_transform(self, transform: Callable) -> 'Pipeline':
        """Add a transformation to the pipeline."""
        self.transforms.append(transform)
        return self
    
    def add_error_handler(self, handler: Callable) -> 'Pipeline':
        """Add an error handler to the pipeline."""
        self.error_handlers.append(handler)
        return self
    
    def set_retry_config(self, count: int, delay: float = 0.1) -> 'Pipeline':
        """Configure retry behavior for failed transforms."""
        self.retry_count = count
        self.retry_delay = delay
        return self
    
    def process(self, data: Any) -> Any:
        """Process data through the synchronous pipeline."""
        result = data
        
        for i, transform in enumerate(self.transforms):
            attempt = 0
            while attempt <= self.retry_count:
                try:
                    result = transform(result)
                    break
                except Exception as e:
                    attempt += 1
                    if attempt > self.retry_count:
                        # Try error handlers
                        handled = False
                        for handler in self.error_handlers:
                            try:
                                result = handler(result, e, i)
                                handled = True
                                break
                            except Exception:
                                continue
                        
                        if not handled:
                            raise TransformError(f"Transform {i} failed after {self.retry_count} retries") from e
                    else:
                        # Wait before retry
                        import time
                        time.sleep(self.retry_delay)
        
        return result
    
    async def process_async(self, data: Any) -> Any:
        """Process data through the asynchronous pipeline."""
        result = data
        
        for i, transform in enumerate(self.transforms):
            attempt = 0
            while attempt <= self.retry_count:
                try:
                    if asyncio.iscoroutinefunction(transform):
                        result = await transform(result)
                    else:
                        result = transform(result)
                    break
                except Exception as e:
                    attempt += 1
                    if attempt > self.retry_count:
                        # Try error handlers
                        handled = False
                        for handler in self.error_handlers:
                            try:
                                if asyncio.iscoroutinefunction(handler):
                                    result = await handler(result, e, i)
                                else:
                                    result = handler(result, e, i)
                                handled = True
                                break
                            except Exception:
                                continue
                        
                        if not handled:
                            raise TransformError(f"Transform {i} failed after {self.retry_count} retries") from e
                    else:
                        # Wait before retry
                        await asyncio.sleep(self.retry_delay)
        
        return result
    
    def stream(self, data_stream) -> Generator[Any, None, None]:
        """Process a stream of data through the pipeline."""
        for item in data_stream:
            try:
                yield self.process(item)
            except Exception as e:
                if not self.error_handlers:
                    raise
                # If we have error handlers, continue with next item
                continue
    
    async def stream_async(self, data_stream) -> AsyncGenerator[Any, None]:
        """Process an async stream of data through the pipeline."""
        if hasattr(data_stream, '__aiter__'):
            async for item in data_stream:
                try:
                    yield await self.process_async(item)
                except Exception as e:
                    if not self.error_handlers:
                        raise
                    # If we have error handlers, continue with next item
                    continue
        else:
            # Handle sync iterable in async context
            for item in data_stream:
                try:
                    yield await self.process_async(item)
                except Exception as e:
                    if not self.error_handlers:
                        raise
                    # If we have error handlers, continue with next item
                    continue
