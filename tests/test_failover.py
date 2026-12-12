import unittest
from src.sentinel import FailoverRPCClient


class TestFailoverClient(unittest.TestCase):
    def test_node_sorting_by_failures_and_latency(self):
        client = FailoverRPCClient(["https://rpc1.local", "https://rpc2.local"])
        client.nodes[0].failures = 2
        client.nodes[1].failures = 0
        client.nodes[1].last_latency_ms = 45.0

        ordered = client._active_nodes()
        self.assertEqual(ordered[0].url, "https://rpc2.local")


if __name__ == "__main__":
    unittest.main()
