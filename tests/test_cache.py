"""跨商户构建缓存服务的端到端演练。

每个用例各自启动一台回环演练设备（控制台事实 + 块存储）和一台缓存服务，
所有读写都经过本地合成协议，实际写入并读回缓存字节。
"""
from __future__ import annotations

import base64
import json
import threading
import unittest
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from support.cache import block_id_of, serve as cache_serve
from support.peer import serve as peer_serve

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "data" / "peer.json"
REVOKED_MATERIALS = json.loads(
    (ROOT / "data" / "changes" / "materials-photo-restricted.json").read_text(encoding="utf-8")
)


class CacheCase(unittest.TestCase):
    def setUp(self):
        self.peer = peer_serve(FIXTURE, 0)
        self.peer_thread = threading.Thread(target=self.peer.serve_forever, daemon=True)
        self.peer_thread.start()
        device_base = f"http://127.0.0.1:{self.peer.server_port}"
        self.cache = cache_serve(device_base, 0)
        self.cache_thread = threading.Thread(target=self.cache.serve_forever, daemon=True)
        self.cache_thread.start()
        self.base = f"http://127.0.0.1:{self.cache.server_port}"

    def tearDown(self):
        self.cache.shutdown()
        self.peer.shutdown()
        self.cache_thread.join(timeout=3)
        self.peer_thread.join(timeout=3)

    def call(self, method, path, payload=None, tenant="store-a", admin=False):
        data = None if payload is None else json.dumps(payload).encode("utf-8")
        request = Request(self.base + path, data=data, method=method)
        request.add_header("X-Cache-Tenant", tenant)
        if admin:
            request.add_header("X-Cache-Role", "admin")
        try:
            response = urlopen(request, timeout=5)
        except HTTPError as error:
            response = error
        with response:
            raw = response.read()
            return response.status, json.loads(raw) if raw else None

    def device(self, method, path, payload=None):
        request = Request(
            f"http://127.0.0.1:{self.peer.server_port}{path}",
            data=None if payload is None else json.dumps(payload).encode("utf-8"),
            method=method,
        )
        try:
            response = urlopen(request, timeout=5)
        except HTTPError as error:
            response = error
        with response:
            raw = response.read()
            return response.status, json.loads(raw) if raw else None

    def replace_materials(self, materials):
        status, _ = self.device("POST", "/control/facts/materials", materials)
        self.assertEqual(status, 204)

    def upload(self, job, artifact, content, tenant, chunk_size=16, digest=None,
               size=None, begin_tenant=None, skip_chunks=()):
        digest = digest or __import__("hashlib").sha256(content).hexdigest()
        status, session = self.call(
            "POST", "/v1/uploads",
            {
                "job": job, "artifact": artifact, "sha256": digest,
                "size": size if size is not None else len(content),
                "chunk_size": chunk_size,
            },
            tenant=begin_tenant or tenant,
        )
        self.assertEqual(status, 200, session)
        upload_id = session["upload"]
        for index in range(session["chunk_count"]):
            if index in skip_chunks:
                continue
            start = index * chunk_size
            body = base64.b64encode(content[start:start + chunk_size]).decode()
            status, reply = self.call(
                "POST", f"/v1/uploads/{upload_id}/chunks/{index}",
                {"body": body}, tenant=tenant,
            )
            self.assertEqual(status, 200, reply)
            self.assertEqual(reply["state"], "applied")
        status, reply = self.call(
            "POST", f"/v1/uploads/{upload_id}/complete", {}, tenant=tenant
        )
        return upload_id, status, reply

    def download_all(self, read_id, chunk_count, tenant):
        chunks = []
        for index in range(chunk_count):
            status, reply = self.call(
                "GET", f"/v1/reads/{read_id}/chunks/{index}", tenant=tenant
            )
            self.assertEqual(status, 200, reply)
            chunks.append(base64.b64decode(reply["body"]))
        return chunks


class QualificationTest(CacheCase):
    def test_public_artifact_is_shared_across_tenants_with_full_basis(self):
        content = b"shared-banner"  # 与设备预置块同字节，上传应直接复用
        _, status, registered = self.upload("j-a", "hero", content, "store-a")
        self.assertEqual(status, 200)
        self.assertEqual(registered["qualification"], "public")
        self.assertEqual(registered["blocks"], [block_id_of(content)])
        # 预置块仍在，且没有被重复写入（代次保持初始 1）。
        status, resource = self.device("GET", f"/resources/{block_id_of(content)}")
        self.assertEqual(status, 200)
        self.assertEqual(resource["revision"], 1)

        status, hit = self.call(
            "POST", "/v1/resolve",
            {"job": "j-b", "artifact": "hero",
             "declared": {"recipe": "banner", "tools": "layout@2", "platform": "linux/amd64"}},
            tenant="store-b",
        )
        self.assertEqual(status, 200)
        self.assertEqual(hit["status"], "hit")
        self.assertEqual(hit["basis"]["qualification"], "public")
        self.assertEqual(hit["basis"]["source_tenant"], "store-a")
        inputs = {entry["input"]: entry for entry in hit["basis"]["inputs"]}
        self.assertEqual(inputs["photo:1"]["publication"], "public")
        self.assertEqual(inputs["font:1"]["publication"], "public")

        chunks = self.download_all(hit["read"], hit["artifact"]["chunk_count"], "store-b")
        self.assertEqual(b"".join(chunks), content)
        # 响应中不出现设备侧地址，下载方无法绕过缓存服务。
        self.assertNotIn("127.0.0.1", json.dumps(hit))

    def test_private_artifact_never_serves_other_tenants_even_with_same_digest(self):
        content = b"tenant-a-private-price-list!!"
        _, status, registered = self.upload("j-c", "sheet", content, "store-a", chunk_size=16)
        self.assertEqual(status, 200)
        self.assertEqual(registered["qualification"], "private")

        # 同摘要、同名字也不构成共享：store-b 没有合格命中，必须自行计算。
        status, miss = self.call(
            "POST", "/v1/resolve", {"job": "j-b", "artifact": "sheet"}, tenant="store-b"
        )
        self.assertEqual(status, 200)
        self.assertEqual(miss["status"], "miss")
        self.assertEqual(miss["evaluated"][0]["candidate"], registered["candidate"])

        # 直接用同配方/同输入清单的视角验证私有边界。
        status, miss = self.call(
            "POST", "/v1/resolve", {"job": "j-c", "artifact": "sheet"}, tenant="store-b"
        )
        self.assertEqual(miss["status"], "miss")
        self.assertIn("所属商户范围", miss["evaluated"][0]["reason"])

        # 所属商户自身仍可命中私有候选。
        status, hit = self.call(
            "POST", "/v1/resolve", {"job": "j-c", "artifact": "sheet"}, tenant="store-a"
        )
        self.assertEqual(status, 200)
        self.assertEqual(hit["status"], "hit")
        self.assertEqual(hit["basis"]["qualification"], "private")

    def test_cache_input_follows_real_upstream_candidate(self):
        content = b"shared-banner"
        self.upload("j-a", "hero", content, "store-a")
        # j-alt 只接受 cache:j-a:hero，平台不同也不允许命中 banner 产物本身。
        derived = b"arm64-derived-artifact-bytes"
        _, status, registered = self.upload("j-alt", "pack", derived, "store-c")
        self.assertEqual(status, 200)
        cache_entry = next(
            entry for entry in registered["basis"]["inputs"]
            if entry["kind"] == "cache"
        )
        self.assertEqual(cache_entry["qualification"], "public")
        self.assertEqual(registered["qualification"], "public")

    def test_unfounded_build_may_keep_bytes_but_cache_never_sells_them(self):
        # 控制台没有任何 j-alt 上游产物时，依据链断在缓存输入上。
        derived = b"no-upstream-proof-here-bytes"
        _, status, registered = self.upload("j-alt", "pack", derived, "store-c")
        self.assertEqual(status, 200)
        self.assertEqual(registered["qualification"], "unfounded")

        status, miss = self.call(
            "POST", "/v1/resolve", {"job": "j-alt", "artifact": "pack"}, tenant="store-c"
        )
        self.assertEqual(miss["status"], "miss")
        self.assertIn("取不到依据", miss["evaluated"][0]["reason"])

        # 管理容量视图中该候选的块不会被当作可用候选占用。
        status, capacity = self.call("GET", "/v1/admin/capacity", tenant="store-c", admin=True)
        self.assertEqual(status, 200)
        self.assertEqual(capacity["committed_bytes"], 0)
        self.assertGreaterEqual(capacity["reclaimable_bytes"], len(derived))


class RevocationTest(CacheCase):
    def test_revocation_stops_new_hits_and_blocked_downstream_is_included(self):
        banner = b"shared-banner"
        self.upload("j-a", "hero", banner, "store-a")
        derived = b"arm64-derived-artifact-bytes"
        _, status, registered = self.upload("j-alt", "pack", derived, "store-c")
        self.assertEqual(registered["qualification"], "public")

        # 撤销 photo:1 的公开认定（同摘要、同标识，仅范围改为 private）。
        self.replace_materials(REVOKED_MATERIALS)

        # j-b 立即不再获得基于 j-a 的命中。
        status, miss = self.call(
            "POST", "/v1/resolve", {"job": "j-b", "artifact": "hero"}, tenant="store-b"
        )
        self.assertEqual(miss["status"], "miss")
        recompute = {item["input"]: item for item in miss["recompute_inputs"]}
        self.assertIn("photo:1", recompute)

        # 受影响的下游 j-alt 产物同样失去资格。
        status, miss = self.call(
            "POST", "/v1/resolve", {"job": "j-alt", "artifact": "pack"}, tenant="store-c"
        )
        self.assertEqual(miss["status"], "miss")

        # store-a 自己仍可在其商户范围内使用私有候选。
        status, hit = self.call(
            "POST", "/v1/resolve", {"job": "j-a", "artifact": "hero"}, tenant="store-a"
        )
        self.assertEqual(hit["status"], "hit")
        self.assertEqual(hit["basis"]["qualification"], "private")

    def test_alternative_public_proof_keeps_serving_same_file(self):
        banner = b"shared-banner"
        self.upload("j-a", "hero", banner, "store-a")
        # j-indep 以独立登记但同字节的 photo:independent 构建，产出同字节文件。
        _, status, registered = self.upload("j-indep", "hero", banner, "store-c")
        self.assertEqual(registered["qualification"], "public")

        self.replace_materials(REVOKED_MATERIALS)
        status, hit = self.call(
            "POST", "/v1/resolve", {"job": "j-b", "artifact": "hero"}, tenant="store-b"
        )
        self.assertEqual(hit["status"], "hit")
        self.assertEqual(hit["basis"]["source_job"], "j-indep")

    def test_revocation_during_read_keeps_sent_data_but_blocks_new_chunks(self):
        content = b"0123456789abcdefABCDEF"  # 22 字节 -> 16 + 6 两块
        self.upload("j-a", "hero", content, "store-a", chunk_size=16)
        status, hit = self.call(
            "POST", "/v1/resolve", {"job": "j-b", "artifact": "hero"}, tenant="store-b"
        )
        read_id = hit["read"]
        status, first = self.call("GET", f"/v1/reads/{read_id}/chunks/0", tenant="store-b")
        self.assertEqual(status, 200)

        self.replace_materials(REVOKED_MATERIALS)
        # 撤销生效后不能再开始交付受影响的块。
        status, error = self.call("GET", f"/v1/reads/{read_id}/chunks/1", tenant="store-b")
        self.assertEqual(status, 409)
        self.assertIn("撤销", error["error"])
        # 已送出的第一块不会被追溯否认。
        self.assertEqual(base64.b64decode(first["body"]), content[:16])
        # 同一候选对所属商户仍在其明确范围内可用。
        status, own = self.call(
            "POST", "/v1/resolve", {"job": "j-a", "artifact": "hero"}, tenant="store-a"
        )
        self.assertEqual(own["status"], "hit")


class UploadTest(CacheCase):
    def test_retry_completes_missing_chunks_and_digest_mismatch_is_rejected(self):
        content = b"0123456789abcdefABCDEF"
        upload_id, _, _ = self.upload(
            "j-a", "hero", content, "store-a", chunk_size=16, skip_chunks=(1,)
        )
        # 未完成时不能登记候选。
        status, error = self.call(
            "POST", f"/v1/uploads/{upload_id}/complete", {}, tenant="store-a"
        )
        self.assertEqual(status, 409)
        # 重试先查询缺口，再补完剩余字节。
        status, view = self.call("GET", f"/v1/uploads/{upload_id}", tenant="store-a")
        self.assertEqual(view["missing_chunks"], [1])
        body = base64.b64encode(content[16:]).decode()
        status, reply = self.call(
            "POST", f"/v1/uploads/{upload_id}/chunks/1", {"body": body}, tenant="store-a"
        )
        self.assertEqual(reply["state"], "applied")
        # 同编号重试是幂等的，不产生新块。
        status, again = self.call(
            "POST", f"/v1/uploads/{upload_id}/chunks/1", {"body": body}, tenant="store-a"
        )
        self.assertEqual(again["state"], "applied")
        status, registered = self.call(
            "POST", f"/v1/uploads/{upload_id}/complete", {}, tenant="store-a"
        )
        self.assertEqual(status, 200)

        # 申报摘要与真实字节不符时拒绝登记，且不产生跨租户误共享。
        bad_digest = "ff" * 32
        _, status, reply = self.upload(
            "j-b", "hero", b"different-bytes-here", "store-b",
            chunk_size=16, digest=bad_digest,
        )
        self.assertEqual(status, 409)
        self.assertIn("摘要", reply["error"])

    def test_storage_hold_keeps_upload_incomplete_and_downloaders_see_nothing(self):
        content = b"hold-me-until-storage-confirms"
        self.device("POST", "/control/hold/put-block", {})
        status, session = self.call(
            "POST", "/v1/uploads",
            {"job": "j-a", "artifact": "hero", "sha256": __import__("hashlib").sha256(content).hexdigest(),
             "size": len(content), "chunk_size": 16},
            tenant="store-a",
        )
        upload_id = session["upload"]
        commands = []
        for index in range(session["chunk_count"]):
            start = index * 16
            body = base64.b64encode(content[start:start + 16]).decode()
            status, reply = self.call(
                "POST", f"/v1/uploads/{upload_id}/chunks/{index}", {"body": body},
                tenant="store-a",
            )
            self.assertEqual(reply["state"], "waiting")
            commands.append(f"put-{upload_id}-{index}")
        # 存储未确认前，下载方完全看不到该候选。
        status, miss = self.call(
            "POST", "/v1/resolve", {"job": "j-b", "artifact": "hero"}, tenant="store-b"
        )
        self.assertEqual(miss["status"], "miss")
        # 演练人员推进所有挂起动作。
        for command in commands:
            self.device("POST", f"/control/complete/{command}", {})
        # 重新补传（同编号同请求）后拿到 applied，再完成登记。
        for index in range(session["chunk_count"]):
            start = index * 16
            body = base64.b64encode(content[start:start + 16]).decode()
            status, reply = self.call(
                "POST", f"/v1/uploads/{upload_id}/chunks/{index}", {"body": body},
                tenant="store-a",
            )
            self.assertEqual(reply["state"], "applied")
        status, registered = self.call(
            "POST", f"/v1/uploads/{upload_id}/complete", {}, tenant="store-a"
        )
        self.assertEqual(status, 200)
        status, hit = self.call(
            "POST", "/v1/resolve", {"job": "j-b", "artifact": "hero"}, tenant="store-b"
        )
        self.assertEqual(hit["status"], "hit")
        self.assertEqual(b"".join(self.download_all(hit["read"], hit["artifact"]["chunk_count"], "store-b")), content)


class CapacityTest(CacheCase):
    def test_capacity_is_retryable_and_recovery_does_not_double_reserve(self):
        # 第一段：无依据候选的字节留在设备上，但不被任何可用候选占用。
        orphan = b"0123456789abcdefABCDEF"
        _, status, registered = self.upload("j-alt", "pack", orphan, "store-c", chunk_size=16)
        self.assertEqual(registered["qualification"], "unfounded")
        status, capacity = self.call("GET", "/v1/admin/capacity", tenant="store-c", admin=True)
        self.assertEqual(capacity["committed_bytes"], 0)
        self.assertEqual(capacity["reclaimable_bytes"], 22)
        # 显式 GC 立即收回，且物理块在设备上拿到 410 代次凭据。
        status, report = self.call("POST", "/v1/admin/gc", {}, tenant="store-a", admin=True)
        self.assertEqual(status, 200)
        self.assertEqual(report["freed_bytes"], 22)
        for block_id in (block_id_of(orphan[:16]), block_id_of(orphan[16:])):
            status, resource = self.device("GET", f"/resources/{block_id}")
            self.assertEqual(status, 410)

        # 第二段：容量 45 下布置 8 + 30 字节两个公开候选（38），再申请 30 字节
        # 时得到可重试 503；被拒绝的请求不预留容量，重试得到同一承诺数字。
        anchor = b"anch-123"  # 正好 8 字节
        self.assertEqual(len(anchor), 8)
        _, status, _ = self.upload("j-a", "hero", anchor, "store-a")
        self.assertEqual(status, 200)
        big = b"x" * 30
        _, status, _ = self.upload("j-indep", "hero", big, "store-c", chunk_size=16)
        self.assertEqual(status, 200)
        rejected_digest = __import__("hashlib").sha256(b"y" * 30).hexdigest()
        status, error = self.call(
            "POST", "/v1/uploads",
            {"job": "j-b", "artifact": "hero", "sha256": rejected_digest,
             "size": 30, "chunk_size": 16},
            tenant="store-b",
        )
        self.assertEqual(status, 503)
        self.assertTrue(error["retryable"])
        status, again = self.call(
            "POST", "/v1/uploads",
            {"job": "j-b", "artifact": "hero", "sha256": rejected_digest,
             "size": 30, "chunk_size": 16},
            tenant="store-b",
        )
        self.assertEqual(again["committed"], 38)
        # 容量视图没有为被拒绝请求登记任何上传会话之外的预留。
        status, capacity = self.call("GET", "/v1/admin/capacity", tenant="store-b", admin=True)
        self.assertEqual(capacity["committed_bytes"], 38)
        self.assertEqual(capacity["upload_reserved_bytes"], 0)

        # 撤销公开认定后，基于 j-a 的跨商户命中停止；但 photo:1 与仍公开的
        # photo:independent 同字节且在控制台 equivalence 组内，j-indep 的
        # 独立公开产出证明继续服务，命中来源必须从 j-a 切换到 j-indep。
        self.replace_materials(REVOKED_MATERIALS)
        status, result = self.call(
            "POST", "/v1/resolve", {"job": "j-b", "artifact": "hero"}, tenant="store-b"
        )
        self.assertEqual(result["status"], "hit")
        self.assertEqual(result["basis"]["source_job"], "j-indep")
        self.assertEqual(result["basis"]["qualification"], "public")
        status, capacity = self.call("GET", "/v1/admin/capacity", tenant="store-b", admin=True)
        # j-a 候选降级为 store-a 私有域，仍占用容量不被回收。
        self.assertEqual(capacity["committed_bytes"], 38)

    def test_shared_physical_block_counted_once_and_reads_pin_blocks(self):
        content = b"shared-banner"  # 13 字节，两个公开候选引用同一物理块
        self.upload("j-a", "hero", content, "store-a")
        self.upload("j-indep", "hero", content, "store-c")
        status, capacity = self.call("GET", "/v1/admin/capacity", tenant="store-a", admin=True)
        self.assertEqual(capacity["committed_bytes"], 13)

        # 打开一次读取但不领取任何块：该作业按规则无需重做，GC 也不能动它。
        status, hit = self.call(
            "POST", "/v1/resolve", {"job": "j-b", "artifact": "hero"}, tenant="store-b"
        )
        read_id = hit["read"]
        status, gc = self.call("POST", "/v1/admin/gc", {}, tenant="store-b", admin=True)
        self.assertEqual(gc["deleted"], [])
        self.call("POST", f"/v1/reads/{read_id}/close", {}, tenant="store-b")

        # 取消的上传会立刻释放其占用块，不再拖住排队作业。
        other = b"0123456789abcdefxy"  # 18 字节，16 + 2 两块
        status, session = self.call(
            "POST", "/v1/uploads",
            {"job": "j-c", "artifact": "sheet",
             "sha256": __import__("hashlib").sha256(other).hexdigest(),
             "size": len(other), "chunk_size": 16},
            tenant="store-a",
        )
        upload_id = session["upload"]
        self.assertEqual(session["chunk_count"], 2)
        for index in range(2):
            body = base64.b64encode(other[index * 16:(index + 1) * 16]).decode()
            self.call("POST", f"/v1/uploads/{upload_id}/chunks/{index}", {"body": body},
                      tenant="store-a")
        status, reply = self.call(
            "POST", f"/v1/uploads/{upload_id}/cancel", {}, tenant="store-a"
        )
        self.assertEqual(reply["state"], "canceled")
        freed = sum(item["size"] for item in reply["reclaimed"]["deleted"])
        self.assertEqual(freed, 18)
        status, capacity = self.call("GET", "/v1/admin/capacity", tenant="store-a", admin=True)
        self.assertEqual(capacity["committed_bytes"], 13)


class AuditAndAccessTest(CacheCase):
    def test_admin_trace_and_tenant_visibility_boundaries(self):
        content = b"shared-banner"
        self.upload("j-a", "hero", content, "store-a")
        self.upload("j-c", "sheet", b"tenant-a-private-price-list!!", "store-a", chunk_size=16)
        status, hit = self.call(
            "POST", "/v1/resolve", {"job": "j-b", "artifact": "hero"}, tenant="store-b"
        )
        chunks = self.download_all(hit["read"], hit["artifact"]["chunk_count"], "store-b")
        self.assertEqual(b"".join(chunks), content)
        # store-b 打开私有产物候选但一块未领：私有候选不允许打开，确认是 miss。
        status, miss = self.call(
            "POST", "/v1/resolve", {"job": "j-b", "artifact": "sheet"}, tenant="store-b"
        )
        self.assertEqual(miss["status"], "miss")
        # 再打开一次公开候选但不领取任何块，用于验证“零领块无需重做”。
        status, idle = self.call(
            "POST", "/v1/resolve", {"job": "j-b", "artifact": "hero"}, tenant="store-b"
        )
        self.assertEqual(idle["status"], "hit")

        # 管理员按作业追查命中依据与重算输入。
        status, admin_view = self.call("GET", "/v1/jobs/j-b/audit", tenant="admin", admin=True)
        self.assertEqual(status, 200)
        self.assertTrue(admin_view["actual_products"])
        self.assertTrue(admin_view["hit_basis"])
        # 实际取过的 hero 能按块追查；只打开未领块的会话单独列出，无需重做。
        delivered = {item["artifact"] for item in admin_view["actual_products"]}
        self.assertIn("hero", delivered)
        idle_reads = {item["read"] for item in admin_view["opened_without_delivery"]}
        self.assertIn(idle["read"], idle_reads)
        used_reads = {item["read"] for item in admin_view["actual_products"]}
        self.assertTrue(used_reads.isdisjoint(idle_reads))

        # 商户只能看自己的作业明细；查别的商户时仅见公开结果。
        status, other = self.call("GET", "/v1/jobs/j-a/audit", tenant="store-b")
        self.assertEqual(status, 200)
        self.assertEqual(other["uploads"], [])
        self.assertEqual(other["misses"], [])
        public_names = {
            item["artifact"] for item in other["actual_products"]
        }
        self.assertNotIn("sheet", public_names)

        # 非管理员不能访问容量管理接口。
        status, error = self.call("GET", "/v1/admin/capacity", tenant="store-b")
        self.assertEqual(status, 403)

    def test_declared_build_mismatch_is_rejected_against_console_record(self):
        status, error = self.call(
            "POST", "/v1/resolve",
            {"job": "j-b", "artifact": "hero",
             "declared": {"tools": "layout@999"}},
            tenant="store-b",
        )
        self.assertEqual(status, 409)
        self.assertIn("tools", error["error"])

    def test_unknown_job_and_other_tenant_upload_are_rejected(self):
        status, error = self.call(
            "POST", "/v1/resolve", {"job": "j-ghost", "artifact": "hero"}, tenant="store-b"
        )
        self.assertEqual(status, 404)
        status, error = self.call(
            "POST", "/v1/uploads",
            {"job": "j-b", "artifact": "hero", "sha256": "ff" * 32,
             "size": 1, "chunk_size": 1},
            tenant="store-a",
        )
        self.assertEqual(status, 403)
        # 缺少身份头也不能匿名使用缓存。
        request = Request(
            self.base + "/v1/resolve",
            data=json.dumps({"job": "j-b", "artifact": "hero"}).encode(),
            method="POST",
        )
        try:
            urlopen(request, timeout=5)
            self.fail("匿名请求应被拒绝")
        except HTTPError as error:
            self.assertEqual(error.code, 401)

    def test_externally_deleted_block_never_serves_partial_artifact(self):
        content = b"0123456789abcdefABCDEF"
        self.upload("j-a", "hero", content, "store-a", chunk_size=16)
        status, hit = self.call(
            "POST", "/v1/resolve", {"job": "j-b", "artifact": "hero"}, tenant="store-b"
        )
        second = block_id_of(content[16:])
        status, resource = self.device("GET", f"/resources/{second}")
        status, receipt = self.device(
            "POST", "/actions/force-delete",
            {"action": "delete-block", "resource": second,
             "expected_revision": resource["revision"], "body": ""},
        )
        self.assertEqual(receipt["state"], "applied")
        status, error = self.call(
            "GET", f"/v1/reads/{hit['read']}/chunks/1", tenant="store-b"
        )
        self.assertEqual(status, 410)
        status, miss = self.call(
            "POST", "/v1/resolve", {"job": "j-b", "artifact": "hero"}, tenant="store-b"
        )
        self.assertEqual(miss["status"], "miss")
        self.assertEqual(miss["evaluated"][0]["reason"], "候选字节在存储中不完整")

    def test_same_digest_substitution_requires_console_equivalence_group(self):
        self.upload("j-indep", "hero", b"shared-banner", "store-c")
        status, hit = self.call(
            "POST", "/v1/resolve", {"job": "j-b", "artifact": "hero"}, tenant="store-b"
        )
        self.assertEqual(hit["basis"]["source_job"], "j-indep")
        self.device("POST", "/control/facts/equivalence", [])
        status, miss = self.call(
            "POST", "/v1/resolve", {"job": "j-b", "artifact": "hero"}, tenant="store-b"
        )
        self.assertEqual(miss["status"], "miss")
        self.assertEqual(
            miss["evaluated"][0]["reason"], "输入清单不存在控制台认可的等价替代"
        )

    def test_chunk_index_is_bound_to_bytes_and_duplicate_blocks_count_once(self):
        # 32 字节且前后两半相同 -> 两个序号指向同一物理块。
        half = b"same-half-123456"
        self.assertEqual(len(half), 16)
        content = half + half
        status, session = self.call(
            "POST", "/v1/uploads",
            {"job": "j-a", "artifact": "hero",
             "sha256": __import__("hashlib").sha256(content).hexdigest(),
             "size": 32, "chunk_size": 16},
            tenant="store-a",
        )
        upload_id = session["upload"]
        body = base64.b64encode(half).decode()
        self.call("POST", f"/v1/uploads/{upload_id}/chunks/0", {"body": body}, tenant="store-a")
        status, reply = self.call(
            "POST", f"/v1/uploads/{upload_id}/chunks/1", {"body": body}, tenant="store-a"
        )
        self.assertEqual(reply["block"], block_id_of(half))
        # 同序号重传同样字节幂等，换成别的字节则被拒绝。
        status, ok = self.call(
            "POST", f"/v1/uploads/{upload_id}/chunks/0", {"body": body}, tenant="store-a"
        )
        self.assertEqual(ok["state"], "applied")
        status, conflict = self.call(
            "POST", f"/v1/uploads/{upload_id}/chunks/0",
            {"body": base64.b64encode(b"other-half-12345").decode()},
            tenant="store-a",
        )
        self.assertEqual(status, 409)
        status, _ = self.call(
            "POST", f"/v1/uploads/{upload_id}/complete", {}, tenant="store-a"
        )
        self.assertEqual(status, 200)
        status, capacity = self.call("GET", "/v1/admin/capacity", tenant="store-a", admin=True)
        # 同一物理块被两个序号引用，容量只计 16 字节一次。
        self.assertEqual(capacity["committed_bytes"], 16)


if __name__ == "__main__":
    unittest.main()
