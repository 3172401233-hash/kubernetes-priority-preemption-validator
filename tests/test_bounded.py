import unittest

from kubernetes_priority_preemption_validator.bounded import (
    BoundedLRUMap,
    BoundedQueue,
    BoundedRing,
    BoundedSet,
)
from kubernetes_priority_preemption_validator.errors import CapacityExceeded
from kubernetes_priority_preemption_validator.models import MemoryLimits, Resource


class ResourceTest(unittest.TestCase):
    def test_resource_vector_arithmetic(self) -> None:
        first = Resource(2000, 4096)
        second = Resource(1000, 1024)
        self.assertEqual(first.add(second), Resource(3000, 5120))
        self.assertEqual(first.sub(second), Resource(1000, 3072))
        self.assertTrue(Resource(2000, 4096).covers(Resource(1500, 3000)))
        self.assertFalse(Resource(1000, 4096).covers(Resource(1500, 1024)))
        self.assertEqual(
            Resource(1000, 1024).deficit(Resource(2000, 512)),
            Resource(0, 512),
        )

    def test_negative_resource_rejected(self) -> None:
        with self.assertRaises(ValueError):
            Resource(-1, 0)

    def test_memory_limits_encode_required_slos(self) -> None:
        limits = MemoryLimits()
        self.assertEqual(limits.convergence_deadline_ms, 5000)
        self.assertAlmostEqual(limits.throughput_min_ratio, 0.80)
        self.assertAlmostEqual(limits.p99_max_ratio, 1.15)
        for key in (
            "max_preemption_records",
            "max_victim_sets",
            "max_scheduler_caches",
            "max_waiting_pods",
        ):
            self.assertGreater(getattr(limits, key), 0)


class BoundedContainerTest(unittest.TestCase):
    def test_ring_is_fifo_and_counts_evictions(self) -> None:
        ring = BoundedRing[str](2)
        for value in ("a", "b", "c"):
            ring.append(value)
        self.assertEqual(ring.snapshot(), ["b", "c"])
        self.assertEqual(ring.total_added, 3)
        self.assertEqual(ring.evicted, 1)
        self.assertLessEqual(len(ring), ring.capacity)

    def test_queue_hard_capacity_rejects_overflow(self) -> None:
        queue = BoundedQueue[str](1)
        queue.append("waiting")
        with self.assertRaises(CapacityExceeded):
            queue.append("overflow")
        self.assertEqual(queue.rejected, 1)

    def test_set_evicts_oldest(self) -> None:
        bounded_set = BoundedSet[str](2)
        bounded_set.add("node-a-pod")
        bounded_set.add("node-b-pod")
        bounded_set.add("node-c-pod")
        self.assertEqual(bounded_set.snapshot(), ["node-b-pod", "node-c-pod"])
        self.assertEqual(bounded_set.evicted, 1)

    def test_lru_map_capacity(self) -> None:
        values = BoundedLRUMap[str, int](2)
        values["a"] = 1
        values["b"] = 2
        values["c"] = 3
        self.assertEqual(list(values.keys()), ["b", "c"])
        self.assertEqual(values.evicted, 1)


if __name__ == "__main__":
    unittest.main()
