"""Queues whose server requires an atomic DS18 marker on every write."""
from bifrost import Client, Ticket
from bifrost_dataset import Isolated
from bifrost_queue import Queue


class ProtectedQueue(Queue):
    """Pass this queue to Control, then use Relay.queue for business operations."""

    def __init__(self, client, name):
        super().__init__(client, name)
        self.route_name = b"bfq20:"+name.hex().encode()
        self.prefix = b"{"+self.route_name+b"}:"
        key = self.prefix+b"dataset18"
        reply = client._request((b"BR.PROTECTION", key))
        if (not isinstance(reply, list) or len(reply) != 2
                or type(reply[0]) is not int or reply[0] != 20):
            raise Isolated("missing server-side queue protection")
        Client._versions(Ticket(b"", key, b"", b""), 1, [reply[1]], 1)
