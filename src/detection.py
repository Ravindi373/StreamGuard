from collections import deque
from statistics import mean, pstdev
from river import anomaly

class Detector:
    def __init__(self):
        self.values = deque(maxlen=60)
        self.ewma = None
        self.model = anomaly.HalfSpaceTrees(n_trees=10, height=5, window_size=50, seed=42)
        self.latest = None

    def score(self, event):
        x = event.value
        late = self.latest is not None and event.ts < self.latest
        center = mean(self.values) if self.values else x
        sd = max(pstdev(self.values), 1e-6) if len(self.values)>1 else 1
        z = (x-center)/sd
        baseline = x if self.ewma is None else self.ewma
        feature = {"value": min(1., max(0., 0.5+z/20))}
        ml = self.model.score_one(feature)
        flag = len(self.values)>=20 and (abs(z)>4 or abs(x-baseline)/sd>5 or (len(self.values)>=50 and ml>0.9))
        if not late:
            self.latest = event.ts
            if not flag or len(self.values)<20:
                self.values.append(x)
                self.ewma = 0.15*x+0.85*baseline
                self.model.learn_one(feature)
        return float(z), float(baseline), float(ml), bool(flag), late
