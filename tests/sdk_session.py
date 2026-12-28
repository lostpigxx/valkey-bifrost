"""Reuse a test connection with the journaled storage client."""
from p14_client import Client, ServerError


class Session(Client):
    """Hold one test connection per stream to avoid exhausting ephemeral ports."""
    def __init__(self, path, peer):
        super().__init__(path)
        self.peer = peer

    def _request(self, parts):
        result = self.peer(*parts)
        if isinstance(result, str) and result.startswith("-"):
            raise ServerError(result[1:])
        return result
