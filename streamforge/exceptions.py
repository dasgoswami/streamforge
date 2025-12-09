"""Custom exceptions for StreamForge."""


class StreamForgeError(Exception):
    """Base exception for all StreamForge errors."""
    pass


class PipelineError(StreamForgeError):
    """Raised when there's an error in pipeline configuration or execution."""
    pass


class TransformationError(StreamForgeError):
    """Raised when a transformation fails."""
    
    def __init__(self, message: str, transform_name: str = None, original_error: Exception = None):
        super().__init__(message)
        self.transform_name = transform_name
        self.original_error = original_error


class RetryExhaustedError(StreamForgeError):
    """Raised when all retry attempts have been exhausted."""
    
    def __init__(self, message: str, attempts: int = None):
        super().__init__(message)
        self.attempts = attempts


class ValidationError(StreamForgeError):
    """Raised when data validation fails."""
    
    def __init__(self, message: str, invalid_data: any = None):
        super().__init__(message)
        self.invalid_data = invalid_data
