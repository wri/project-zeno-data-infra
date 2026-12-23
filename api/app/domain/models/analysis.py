class Analysis:
    """An analysis and its state. `error_code` and `error_message` say why a
    failed analysis failed, when the reason is one to show to clients."""

    def __init__(self, result, metadata, status, error_code=None, error_message=None):
        self.result = result
        self.metadata = metadata
        self.status = status
        self.error_code = error_code
        self.error_message = error_message

    def __eq__(self, other):
        if not isinstance(other, Analysis):
            return NotImplemented  # Or raise TypeError
        return (
            self.result == other.result
            and self.metadata == other.metadata
            and self.status == other.status
            and self.error_code == other.error_code
            and self.error_message == other.error_message
        )

    def __repr__(self):
        return (
            f"Analytics({self.result}, {self.metadata}, {self.status}, "
            f"{self.error_code}, {self.error_message})"
        )
