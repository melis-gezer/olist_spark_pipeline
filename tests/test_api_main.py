from fastapi.testclient import TestClient

from src.api_main import app


client = TestClient(app)


def test_health_ok():
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}


def test_daily_kpis_endpoint():
    resp = client.get("/kpis/daily")
    assert resp.status_code == 200
    data = resp.json()
    assert isinstance(data, list)
    if data:  # boş olmayan durumda ilk elementte order_date bekleyelim
        assert "order_date" in data[0]


def test_state_kpis_min_orders_filter():
    resp = client.get("/kpis/state?min_orders=10")
    assert resp.status_code == 200
    data = resp.json()
    for row in data:
        assert row["orders_count"] >= 10
