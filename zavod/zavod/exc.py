class ZavodException(Exception):
    """Generic root exception for Zavod"""


class RunFailedException(ZavodException):
    pass


class UnacceptedReviewsError(ZavodException):
    """Raised when a run has extraction reviews that nobody accepted yet."""


class ConfigurationException(ZavodException):
    def __init__(self, message: str) -> None:
        self.message = message
