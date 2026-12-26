import threading

from notifications import NotificationStore


def test_queue_dedupe_claim_ack_and_lease(tmp_path):
    db = str(tmp_path / "n.db")
    q = NotificationStore(db)
    assert q.enqueue({"task_id": "t", "title": "a", "dedupe_key": "k"}) == 1
    assert q.enqueue({"task_id": "t", "title": "a", "dedupe_key": "k"}) is None

    n = q.claim()
    assert n["id"] == 1 and n["status"] == "sending" and n["payload"] == {}
    assert q.claim() is None                     # leased, not re-handed out
    assert NotificationStore(db, lease_s=-1).claim()["id"] == 1  # lease expired -> retried
    assert q.ack(1) and not q.ack(1)
    assert [r["status"] for r in q.list()] == ["sent"]


def test_concurrent_claims_never_share_a_row(tmp_path):
    q = NotificationStore(str(tmp_path / "n.db"))
    for i in range(50):
        q.enqueue({"task_id": "t", "title": str(i)})
    got: list[int] = []

    def worker():
        while (n := q.claim()) is not None:
            got.append(n["id"])

    ts = [threading.Thread(target=worker) for _ in range(8)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    assert sorted(got) == list(range(1, 51))
