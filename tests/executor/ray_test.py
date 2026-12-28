from __future__ import annotations

from taps.executor.ray import RayConfig


def _sum(values: list[int], start: int = 0) -> int:
    return sum(values, start)  # pragma: no cover


def test_ray_executor() -> None:
    config = RayConfig(address='local', num_cpus=2)
    executor = config.get_executor()
    assert isinstance(repr(executor), str)

    with executor:
        future = executor.submit(_sum, [1, 2], start=-3)
        assert future.result() == 0

        future = executor.submit(_sum, [1, 2, 3], start=-6)
        assert future.result() == 0

        output = executor.map(abs, [1, -1])
        assert list(output) == [1, 1]
