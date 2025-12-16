import asyncio
import json
from typing import Any, Callable, Dict, List, Optional, Union
from .exceptions import TransformError


class Transform:
    """Base class for all transforms."""
    
    def __call__(self, data: Any) -> Any:
        raise NotImplementedError
    
    def __and__(self, other: 'Transform') -> 'CompositeTransform':
        """Chain transforms using & operator."""
        return CompositeTransform([self, other])


class CompositeTransform(Transform):
    """Combines multiple transforms into a single transform."""
    
    def __init__(self, transforms: List[Transform]):
        self.transforms = transforms
    
    def __call__(self, data: Any) -> Any:
        result = data
        for transform in self.transforms:
            result = transform(result)
        return result
    
    async def __call_async__(self, data: Any) -> Any:
        result = data
        for transform in self.transforms:
            if hasattr(transform, '__call_async__'):
                result = await transform.__call_async__(result)
            elif asyncio.iscoroutinefunction(transform):
                result = await transform(result)
            else:
                result = transform(result)
        return result


class MapTransform(Transform):
    """Apply a function to each item in an iterable."""
    
    def __init__(self, func: Callable):
        self.func = func
    
    def __call__(self, data: Any) -> Any:
        if hasattr(data, '__iter__') and not isinstance(data, (str, bytes)):
            return [self.func(item) for item in data]
        else:
            return self.func(data)
    
    async def __call_async__(self, data: Any) -> Any:
        if hasattr(data, '__iter__') and not isinstance(data, (str, bytes)):
            if asyncio.iscoroutinefunction(self.func):
                return [await self.func(item) for item in data]
            else:
                return [self.func(item) for item in data]
        else:
            if asyncio.iscoroutinefunction(self.func):
                return await self.func(data)
            else:
                return self.func(data)


class FilterTransform(Transform):
    """Filter items based on a predicate function."""
    
    def __init__(self, predicate: Callable[[Any], bool]):
        self.predicate = predicate
    
    def __call__(self, data: Any) -> Any:
        if hasattr(data, '__iter__') and not isinstance(data, (str, bytes)):
            return [item for item in data if self.predicate(item)]
        else:
            return data if self.predicate(data) else None
    
    async def __call_async__(self, data: Any) -> Any:
        if hasattr(data, '__iter__') and not isinstance(data, (str, bytes)):
            if asyncio.iscoroutinefunction(self.predicate):
                result = []
                for item in data:
                    if await self.predicate(item):
                        result.append(item)
                return result
            else:
                return [item for item in data if self.predicate(item)]
        else:
            if asyncio.iscoroutinefunction(self.predicate):
                return data if await self.predicate(data) else None
            else:
                return data if self.predicate(data) else None


class JSONTransform(Transform):
    """Parse or serialize JSON data."""
    
    def __init__(self, mode: str = 'parse'):
        if mode not in ('parse', 'serialize'):
            raise ValueError("Mode must be 'parse' or 'serialize'")
        self.mode = mode
    
    def __call__(self, data: Any) -> Any:
        try:
            if self.mode == 'parse':
                if isinstance(data, str):
                    return json.loads(data)
                else:
                    raise TransformError(f"Cannot parse non-string data: {type(data)}")
            else:  # serialize
                return json.dumps(data)
        except json.JSONDecodeError as e:
            raise TransformError(f"Invalid JSON: {e}") from e
        except TypeError as e:
            raise TransformError(f"Cannot serialize data: {e}") from e


class ValidationTransform(Transform):
    """Validate data against a schema or predicate."""
    
    def __init__(self, validator: Callable[[Any], bool], error_message: str = "Validation failed"):
        self.validator = validator
        self.error_message = error_message
    
    def __call__(self, data: Any) -> Any:
        try:
            is_valid = self.validator(data)
        except Exception as e:
            raise TransformError(f"Validation error: {e}") from e
        
        if not is_valid:
            raise TransformError(self.error_message)
        
        return data
    
    async def __call_async__(self, data: Any) -> Any:
        try:
            if asyncio.iscoroutinefunction(self.validator):
                is_valid = await self.validator(data)
            else:
                is_valid = self.validator(data)
        except Exception as e:
            raise TransformError(f"Validation error: {e}") from e
        
        if not is_valid:
            raise TransformError(self.error_message)
        
        return data


# Convenience functions
def map_transform(func: Callable) -> MapTransform:
    """Create a map transform."""
    return MapTransform(func)


def filter_transform(predicate: Callable[[Any], bool]) -> FilterTransform:
    """Create a filter transform."""
    return FilterTransform(predicate)


def json_parse() -> JSONTransform:
    """Create a JSON parse transform."""
    return JSONTransform('parse')


def json_serialize() -> JSONTransform:
    """Create a JSON serialize transform."""
    return JSONTransform('serialize')


def validate(validator: Callable[[Any], bool], error_message: str = "Validation failed") -> ValidationTransform:
    """Create a validation transform."""
    return ValidationTransform(validator, error_message)
