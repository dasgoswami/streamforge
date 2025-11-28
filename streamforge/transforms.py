"""Transformation operators for StreamForge pipelines."""

import asyncio
from typing import Any, Awaitable, Callable, Optional, TypeVar, Union

T = TypeVar('T')
U = TypeVar('U')


class Transform:
    """Synchronous transformation operator."""
    
    def __init__(self, func: Callable[[T], U]):
        self.func = func
    
    def apply(self, item: T) -> U:
        """Apply the transformation to an item."""
        return self.func(item)
    
    @classmethod
    def map(cls, func: Callable[[T], U]) -> 'Transform':
        """Create a mapping transformation."""
        return cls(func)
    
    @classmethod
    def filter(cls, predicate: Callable[[T], bool]) -> 'Transform':
        """Create a filtering transformation."""
        def filter_func(item: T) -> Optional[T]:
            return item if predicate(item) else None
        return cls(filter_func)
    
    @classmethod
    def reduce(cls, func: Callable[[T, T], T], initial: Optional[T] = None) -> 'Transform':
        """Create a reducing transformation (accumulates state)."""
        def reduce_func(items):
            if not items:
                return initial
            result = items[0] if initial is None else initial
            start_idx = 1 if initial is None else 0
            for item in items[start_idx:]:
                result = func(result, item)
            return result
        return cls(reduce_func)
    
    @classmethod
    def flat_map(cls, func: Callable[[T], list]) -> 'Transform':
        """Create a flat mapping transformation that flattens results."""
        def flat_map_func(item: T):
            result = func(item)
            return result if isinstance(result, list) else [result]
        return cls(flat_map_func)


class AsyncTransform:
    """Asynchronous transformation operator."""
    
    def __init__(self, func: Callable[[T], Union[U, Awaitable[U]]]):
        self.func = func
    
    async def apply(self, item: T) -> U:
        """Apply the async transformation to an item."""
        result = self.func(item)
        if asyncio.iscoroutine(result):
            return await result
        return result
    
    @classmethod
    def map(cls, func: Callable[[T], Union[U, Awaitable[U]]]) -> 'AsyncTransform':
        """Create an async mapping transformation."""
        return cls(func)
    
    @classmethod
    def filter(cls, predicate: Callable[[T], Union[bool, Awaitable[bool]]]) -> 'AsyncTransform':
        """Create an async filtering transformation."""
        async def filter_func(item: T) -> Optional[T]:
            pred_result = predicate(item)
            if asyncio.iscoroutine(pred_result):
                pred_result = await pred_result
            return item if pred_result else None
        return cls(filter_func)
    
    @classmethod
    def batch(cls, size: int) -> 'AsyncTransform':
        """Create a batching transformation."""
        def batch_func(items):
            if not isinstance(items, list):
                items = [items]
            return [items[i:i + size] for i in range(0, len(items), size)]
        return cls(batch_func)
    
    @classmethod
    def delay(cls, seconds: float) -> 'AsyncTransform':
        """Create a delay transformation for rate limiting."""
        async def delay_func(item: T) -> T:
            await asyncio.sleep(seconds)
            return item
        return cls(delay_func)