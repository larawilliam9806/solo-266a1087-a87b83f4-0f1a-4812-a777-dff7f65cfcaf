"""并发上限、满载分流、结果未知与逐条尝试记录的端到端测试。"""

import time

from tests.conftest import cget, cpost


def _limit(coord: str, sid: str, n: int):
    r = cpost(f"{coord}/api/slots/{sid}/limit", {"max_concurrency": n})
    assert r.status_code == 200, r.text
    return r.json()


def _instance_state(inst_url: str) -> dict:
    return cget(f"{inst_url}/state").json()


def test_preferred_overloaded_spills_to_other_instance(cluster):
    """轮询首选 = a；a 满载(429)时立即改试 b，并逐条记录两次尝试。"""
    coord = cluster["coord_url"]
    # a 上限 1 + 慢响应：先占住唯一名额（轮询第一条请求首选 a）
    _limit(coord, "a", 1)
    cpost(f"{coord}/api/slots/a/slow", {"delay": 3.0})

    import threading

    holder = {}

    def occupy():
        holder["r"] = cpost(f"{coord}/api/requests",
                            {"count": 1, "mode": "round_robin"})

    t = threading.Thread(target=occupy)
    t.start()
    time.sleep(0.5)  # 第一条请求已占住 a 的唯一名额
    assert _instance_state(cluster["a"].url)["in_flight"] == 1

    # 新一次 /api/requests 的轮询首选仍是 a：a 429 -> 立即改试 b -> 200
    r = cpost(f"{coord}/api/requests", {"count": 1, "mode": "round_robin"})
    body = r.json()
    assert body["accepted"] == 1
    assert body["rejected"] == 0
    item = body["results"][0]
    assert item["outcome"] == "accepted"
    assert item["slot"] == "b"
    assert [a["slot"] for a in item["attempts"]] == ["a", "b"]
    assert [a["outcome"] for a in item["attempts"]] == ["rejected", "accepted"]
    assert item["attempts"][0]["preferred"] is True
    assert item["attempts"][1]["preferred"] is False

    t.join(timeout=10)
    assert holder["r"].json()["accepted"] == 1


def test_both_full_is_overloaded_not_spillover(cluster):
    """两台都设置上限 0 等价（下限 1）+ 各占满后，两台都明确 429 -> 双机满载。"""
    coord = cluster["coord_url"]
    _limit(coord, "a", 1)
    _limit(coord, "b", 1)
    cpost(f"{coord}/api/slots/a/slow", {"delay": 3.0})
    cpost(f"{coord}/api/slots/b/slow", {"delay": 3.0})

    import threading

    def fire():
        cpost(f"{coord}/api/requests", {"count": 2, "mode": "round_robin"})

    t = threading.Thread(target=fire)
    t.start()
    time.sleep(0.5)

    r = cpost(f"{coord}/api/requests", {"count": 4, "mode": "round_robin"})
    body = r.json()
    assert body["accepted"] == 0
    assert body["rejected"] == 4
    assert body["overloaded"] == 4
    for item in body["results"]:
        assert item["outcome"] == "overloaded"
        assert len(item["attempts"]) == 2
        assert [a["outcome"] for a in item["attempts"]] == ["rejected", "rejected"]
    t.join(timeout=10)


def test_lowering_limit_keeps_inflight_and_accepts_after_drain_below_limit(cluster):
    """调低上限不打断在途请求；在途数降到新上限以下才接新单。"""
    coord = cluster["coord_url"]
    _limit(coord, "a", 5)
    cpost(f"{coord}/api/slots/a/slow", {"delay": 2.0})

    import threading

    # 先让 a 接 3 个在途请求
    def fire3():
        import httpx

        httpx.post(f"{cluster['a'].url}/work", timeout=10)

    threads = [threading.Thread(target=fire3) for _ in range(3)]
    for t in threads:
        t.start()
    time.sleep(0.4)

    st = _instance_state(cluster["a"].url)
    assert st["in_flight"] == 3

    # 调低到 1：3 个在途请求继续跑，不会被打断
    snap = _limit(coord, "a", 1)
    assert snap["max_concurrency"] == 1
    st = _instance_state(cluster["a"].url)
    assert st["in_flight"] == 3
    assert st["max_concurrency"] == 1

    # 立即发新请求：a 满载应 429；直接打实例确认
    import httpx

    r = httpx.post(f"{cluster['a'].url}/work")
    assert r.status_code == 429

    for t in threads:
        t.join(timeout=10)
    # 在途归零后，新请求才会被接受，且之前的 3 个都已完成计数
    st = _instance_state(cluster["a"].url)
    assert st["in_flight"] == 0
    assert st["completed_requests"] == 3
    r = httpx.post(f"{cluster['a'].url}/work")
    assert r.status_code == 200


def test_forward_timeout_marks_unknown_and_still_counts_completion(cluster):
    """转发超时 -> 结果未知、停止转发；实例端最终完成仍计入 /metrics。"""
    coord = cluster["coord_url"]
    # 只让 a 接单（轮询 + b drain），慢响应长于转发超时
    cpost(f"{coord}/api/slots/b/drain")
    cpost(f"{coord}/api/slots/a/slow", {"delay": 2.0})
    cpost(f"{coord}/api/config/work-timeout", {"timeout": 0.5})

    r = cpost(f"{coord}/api/requests", {"count": 1, "mode": "round_robin"})
    body = r.json()
    assert body["accepted"] == 0
    assert body["unknown"] == 1
    item = body["results"][0]
    assert item["outcome"] == "unknown"
    # 只尝试了首选实例，超时后不再向另一台转发
    assert len(item["attempts"]) == 1
    assert item["attempts"][0]["slot"] == "a"
    assert item["attempts"][0]["outcome"] == "unknown"

    # 等实例端把请求做完，再采样：这条“结果未知”的请求仍会被计入全站总数
    time.sleep(2.0)
    assert _instance_state(cluster["a"].url)["completed_requests"] == 1
    cpost(f"{coord}/api/slots/a/sample")
    text = cget(f"{coord}/metrics").text
    for line in text.splitlines():
        if line.startswith("site_completed_requests_total"):
            assert int(line.split()[1]) == 1
            break
    else:
        raise AssertionError("缺少 site_completed_requests_total")

    # 恢复超时设置，避免影响其它请求
    cpost(f"{coord}/api/config/work-timeout", {"timeout": 30})


def test_attempts_are_listed_per_request_and_preferred_rule_preserved(cluster):
    """轮询首选规则不变：无满载时每条请求只尝试首选实例。"""
    coord = cluster["coord_url"]
    r = cpost(f"{coord}/api/requests", {"count": 4, "mode": "round_robin"})
    body = r.json()
    assert body["accepted"] == 4
    assert body["unknown"] == 0
    for i, item in enumerate(body["results"]):
        assert item["n"] == i
        assert item["outcome"] == "accepted"
        assert len(item["attempts"]) == 1
        assert item["attempts"][0]["preferred"] is True
    # 轮询：a, b, a, b
    assert [x["attempts"][0]["slot"] for x in body["results"]] == ["a", "b", "a", "b"]


def test_unknown_does_not_spill_even_when_other_instance_available(cluster):
    """首选超时后，即使另一台空闲也不重发（避免重复请求）。"""
    coord = cluster["coord_url"]
    cpost(f"{coord}/api/slots/a/slow", {"delay": 2.0})
    cpost(f"{coord}/api/config/work-timeout", {"timeout": 0.5})

    r = cpost(f"{coord}/api/requests", {"count": 1, "mode": "round_robin"})
    item = r.json()["results"][0]
    assert item["attempts"][0]["slot"] == "a"  # 首选 a
    assert item["outcome"] == "unknown"
    assert len(item["attempts"]) == 1
    # b 完全没被尝试过
    assert _instance_state(cluster["b"].url)["completed_requests"] == 0
    cpost(f"{coord}/api/config/work-timeout", {"timeout": 30})
