"""Custom exceptions for StreamForge."""


class StreamForgeError(Exception):
    """Base exception for StreamForge errors."""
    pass


class PipelineError(StreamForgeError):
    """Exception raised during pipeline execution."""
    
    def __init__(self, message: str, transform_index: int = None, original_error: Exception = None):
        """Initialize pipeline error.
        
        Args:
            message: Error description
            transform_index: Index of the transform that failed
            original_error: The original exception that caused this error
        """
        super().__init__(message)
        self.transform_index = transform_index
        self.original_error = original_error


class TransformError(StreamForgeError):
    """Exception raised during data transformation."""
    pass


class RetryExhaustedError(StreamForgeError):
    """Exception raised when retry attempts are exhausted."""
    
    def __init__(self, attempts: int, last_error: Exception):
        """Initialize retry exhausted error.
        
        Args:
            attempts: Number of retry attempts made
            last_error: The final error that caused failure
        """
        super().__init__(f"Retry exhausted after {attempts} attempts")
        self.attempts = attempts
        self.last_error = last_error
