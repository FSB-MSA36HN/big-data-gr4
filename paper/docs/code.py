from abc import ABC, abstractmethod
import random

# 1. STRATEGY interface chung
class MissingValueStrategy(ABC):
    @abstractmethod
    def clean(self, values: list[float | None]) -> list[float]:
        pass

# 2. Các Concrete Strategy (cắm/rút độc lập, không sửa code lõi)
class DateInterpolationStrategy(MissingValueStrategy):
    def clean(self, values):
        # Ví dụ: nội suy tuyến tính / giá trị gần nhất cho chuỗi thời gian
        last = 0.0
        out = []
        for v in values:
            if v is None:
                out.append(last)
            else:
                last = v
                out.append(v)
        return out

class MedianImputationStrategy(MissingValueStrategy):
    def clean(self, values):
        valid = sorted(v for v in values if v is not None)
        med = valid[len(valid) // 2] if valid else 0.0
        return [med if v is None else v for v in values]

class RandomRangeStrategy(MissingValueStrategy):
    # Giống giả mã [Min(c), Max(c)] trong bài báo (chỉ nên dùng minh họa)
    def clean(self, values):
        valid = [v for v in values if v is not None]
        lo, hi = (min(valid), max(valid)) if valid else (0.0, 0.0)
        return [random.uniform(lo, hi) if v is None else v for v in values]

# 3. CONTEXT (Runtime Dispatcher)
class CleaningContext:
    def __init__(self, strategy: MissingValueStrategy):
        self._strategy = strategy

    def set_strategy(self, strategy: MissingValueStrategy):
        self._strategy = strategy  # Đổi chiến lược lúc runtime

    def run(self, values):
        return self._strategy.clean(values)

# 4. Client / Learning Module chọn chiến lược theo ngữ cảnh
ctx = CleaningContext(DateInterpolationStrategy())
print("Date:", ctx.run([10.0, None, 12.0]))

ctx.set_strategy(MedianImputationStrategy())
print("Median:", ctx.run([10.0, None, 1000.0]))  # Bền vững với outlier hơn min/max
