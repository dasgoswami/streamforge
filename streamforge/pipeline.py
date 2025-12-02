"""Core pipeline implementation for StreamForge."""

import asyncio
from typing import Any, Callable, List, Optional, Union, AsyncIterator
from dataclasses import dataclass
from enum import Enum


class ExecutionMode(Enum):
    """Pipeline execution modes."""
    SYNC = "sync"
    ASYNC = "async"


@dataclass
class RetryConfig:
    """Configuration for retry mechanisms."""
    max_attempts: int = 3
    delay: float = 1.0
    backoff_factor: float = 2.0
    exceptions: tuple = (Exception,)


class Pipeline:
    """Main pipeline class for chaining transformations."""
    
    def __init__(self, mode: ExecutionMode = ExecutionMode.SYNC):
        """Initialize pipeline with execution mode.
        
        Args:
            mode: Execution mode (sync or async)
        """
        self._transforms: List[Callable] = []
        self._mode = mode
        self._retry_config = RetryConfig()
        self._error_handlers: List[Callable] = []
    
    def add_transform(self, transform: Callable) -> 'Pipeline':
        """Add a transformation to the pipeline.
        
        Args:
            transform: Function to transform data
            
        Returns:
            Self for method chaining
        """
        self._transforms.append(transform)
        return self
    
    def with_retry(self, config: RetryConfig) -> 'Pipeline':
        """Configure retry behavior.
        
        Args:
            config: Retry configuration
            
        Returns:
            Self for method chaining
        """
        self._retry_config = config
        return self
    
    def on_error(self, handler: Callable) -> 'Pipeline':
        """Add error handler.
        
        Args:
            handler: Function to handle errors
            
        Returns:
            Self for method chaining
        """
        self._error_handlers.append(handler)
        return self
    
    async def _execute_with_retry(self, transform: Callable, data: Any) -> Any:
        """Execute transform with retry logic.
        
        Args:
            transform: Transform function to execute
            data: Input data
            
        Returns:
            Transformed data
            
        Raises:
            Exception: If all retry attempts fail
        """
        last_exception = None
        delay = self._retry_config.delay
        
        for attempt in range(self._retry_config.max_attempts):
            try:
                if asyncio.iscoroutinefunction(transform):
                    return await transform(data)
                else:
                    return transform(data)
            except self._retry_config.exceptions as e:
                last_exception = e
                if attempt < self._retry_config.max_attempts - 1:
                    await asyncio.sleep(delay)
                    delay *= self._retry_config.backoff_factor
                    
                # Notify error handlers
                for handler in self._error_handlers:
                    try:
                        if asyncio.iscoroutinefunction(handler):
                            await handler(e, attempt + 1, data)
                        else:
                            handler(e, attempt + 1, data)
                    except Exception:
                        pass  # Don't let error handlers break the pipeline
        
        raise last_exception
    
    def execute(self, data: Any) -> Any:
        """Execute pipeline synchronously.
        
        Args:
            data: Input data to transform
            
        Returns:
            Transformed data
        """
        if self._mode == ExecutionMode.ASYNC:
            raise ValueError("Cannot execute async pipeline synchronously")
            
        result = data
        for transform in self._transforms:
            result = transform(result)
        return result
    
    async def execute_async(self, data: Any) -> Any:
        """Execute pipeline asynchronously.
        
        Args:
            data: Input data to transform
            
        Returns:
            Transformed data
        """
        result = data
        for transform in self._transforms:
            result = await self._execute_with_retry(transform, result)
        return result
    
    async def stream(self, data_stream: AsyncIterator[Any]) -> AsyncIterator[Any]:
        """Process streaming data through the pipeline.
        
        Args:
            data_stream: Async iterator of input data
            
        Yields:
            Transformed data items
        """
        async for item in data_stream:
            try:
                result = await self.execute_async(item)
                yield result
            except Exception as e:
                # Final error handling - could yield error or skip
                for handler in self._error_handlers:
                    try:
                        if asyncio.iscoroutinefunction(handler):
                            await handler(e, -1, item)
                        else:
                            handler(e, -1, item)
                    except Exception:
                        pass
