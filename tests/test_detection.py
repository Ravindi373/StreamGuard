import pytest
from src.common import Event, now
from src.detection import Detector

def event(value):
    return Event(id="test",source="sim",metric="temp",ts=now(),value=value)

def test_spike():
    d=Detector()
    for i in range(30):
        d.score(event(10+i%2))
    assert d.score(event(100))[3]

def test_invalid():
    with pytest.raises(ValueError):
        event(float("nan"))
