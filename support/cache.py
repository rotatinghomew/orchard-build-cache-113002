"""跨商户构建缓存服务。

缓存服务位于构建机与本地演练设备（构建控制台事实 + 块存储）之间：

* 构建机申报作业与命名产物，服务把候选产物绑定到控制台为该作业记录的
  配方、工具版本、平台和不可变输入；
* 只有完整依赖链都能证明公开的候选才能跨商户命中，私有候选只在所属商户
  范围内有效，依据缺失的候选永不出售命中；
* 每次取块都按控制台当前事实重新评估资格，撤销生效后不再交付新块；
* 上传按内容寻址块写入存储并逐块核对落盘字节，支持同编号补传；
* 容量按真实物理块核算，回收只删除不再被可用候选、有效读取或合法上传
  引用的块，并以存储删除回执为准。

仅使用 Python 3.11 标准库。
"""
from __future__ import annotations

import argparse
import base64
import binascii
import hashlib
import json
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import RLock
from urllib.error import HTTPError, URLError
from urllib.parse import unquote, urlsplit
from urllib.request import Request, urlopen

BLOCK_PREFIX = "block-"
RETRYABLE_CAPACITY = "capacity-exhausted"


class DeviceError(RuntimeError):
    """演练设备不可用或返回了无法处理的响应。"""


class ProtocolError(Exception):
    """构建机请求不符合缓存协议。"""

    def __init__(self, status, message):
        super().__init__(message)
        self.status = status
        self.message = message


# --------------------------------------------------------------------------- #
# 设备侧客户端：控制台事实与块存储都经由本地合成协议访问
# --------------------------------------------------------------------------- #
class DeviceClient:
    def __init__(self, base, timeout=5):
        self.base = base.rstrip("/")
        self.timeout = timeout

    def _call(self, method, path, payload=None):
        data = None if payload is None else json.dumps(payload).encode("utf-8")
        request = Request(self.base + path, data=data, method=method)
        if data is not None:
            request.add_header("Content-Type", "application/json")
        try:
            response = urlopen(request, timeout=self.timeout)
        except HTTPError as error:
            response = error
        except URLError as error:  # 控制台或存储中断
            raise DeviceError(str(error)) from error
        with response:
            raw = response.read()
            try:
                body = json.loads(raw) if raw else None
            except ValueError as error:
                raise DeviceError(f"设备返回了非 JSON 内容: {path}") from error
            return response.status, body

    def health(self):
        return self._call("GET", "/health")

    def facts(self, kind):
        status, body = self._call("GET", f"/facts/{kind}")
        if status != 200 or not isinstance(body, list):
            raise DeviceError(f"无法取得控制台事实 {kind}: {status}")
        return body

    def resource(self, resource_id):
        status, body = self._call("GET", f"/resources/{resource_id}")
        if status not in (200, 404, 410):
            raise DeviceError(f"资源 {resource_id} 状态异常: {status}")
        return status, body or {}

    def submit(self, command_id, action, resource_id, expected_revision, body_b64):
        payload = {
            "action": action,
            "resource": resource_id,
            "expected_revision": expected_revision,
            "body": body_b64,
        }
        status, receipt = self._call("POST", f"/actions/{command_id}", payload)
        if status not in (200, 202) or not isinstance(receipt, dict):
            raise DeviceError(f"动作 {command_id} 提交失败: {status}")
        return receipt


# --------------------------------------------------------------------------- #
# 纯函数：摘要、分块、事实解析、资格判定
# --------------------------------------------------------------------------- #
def sha256_hex(raw):
    return hashlib.sha256(raw).hexdigest()


def block_id_of(raw):
    return BLOCK_PREFIX + sha256_hex(raw)


def is_block_id(value):
    if not isinstance(value, str) or not value.startswith(BLOCK_PREFIX):
        return False
    digest = value[len(BLOCK_PREFIX):]
    return len(digest) == 64 and all(ch in "0123456789abcdef" for ch in digest)


def is_sha256_hex(value):
    return isinstance(value, str) and len(value) == 64 and all(
        ch in "0123456789abcdef" for ch in value
    )


def chunk_plan(size, chunk_size):
    return [min(chunk_size, size - offset) for offset in range(0, size, chunk_size)]


def parse_cache_input(value):
    parts = value.split(":")
    if len(parts) != 3 or parts[0] != "cache" or not parts[1] or not parts[2]:
        return None
    return parts[1], parts[2]


class Facts:
    """控制台当前事实的只读快照。"""

    def __init__(self, jobs, materials, equivalence, limits):
        self.jobs = {job["job"]: job for job in jobs}
        self.materials = {}
        for record in materials:
            self.materials.setdefault(record["input"], []).append(record)
        self.equivalence = equivalence
        limits = limits or [{}]
        limit = limits[0]
        self.byte_capacity = int(limit.get("byte_capacity", 0))
        self.max_chunk_bytes = int(limit.get("max_chunk_bytes", 1 << 20))
        self.groups = {}
        for group in equivalence:
            for input_id in group.get("inputs", []):
                self.groups.setdefault(input_id, set()).update(
                    name for name in group.get("inputs", []) if name != input_id
                )

    def material(self, input_id):
        records = self.materials.get(input_id)
        if not records:
            return None
        return max(records, key=lambda record: record.get("revision", 0))

    def equivalent(self, left, right):
        if left == right:
            return True
        return right in self.groups.get(left, ())

    def inputs_match(self, requesting, candidate):
        """两个作业的输入清单是否构成控制台允许的一一替代。"""
        if len(requesting) != len(candidate):
            return False
        remaining = list(candidate)
        for input_id in requesting:
            found = None
            for index, other in enumerate(remaining):
                if not self.equivalent(input_id, other):
                    continue
                if input_id == other:
                    # 同一标识（含 cache: 输入）由控制台记录本身保证一致。
                    found = index
                    break
                left = self.material(input_id)
                right = self.material(other)
                # 控制台 equivalence 只登记同字节替代，摘要必须仍然一致。
                if (
                    left is not None
                    and right is not None
                    and left.get("sha256") == right.get("sha256")
                ):
                    found = index
                    break
            if found is None:
                return False
            remaining.pop(found)
        return not remaining


def qualify_candidate(candidate, facts, candidates_by_job, stack=()):
    """追溯候选产物的公开资格。

    返回 (级别, 依据链)；级别为 public / private / unfounded。
    缓存输入沿真实使用的上游候选递归，控制台记录是唯一事实来源。
    private 级别只在全部私有输入归属同一商户时成立，该商户记录在
    依据链的 ``domain`` 上；跨多个商户的私有组合对任何调用方都不成立。
    """
    key = (candidate["job"], candidate["artifact"])
    if key in stack:
        return "unfounded", [{"input": None, "reason": "检测到缓存依赖环，资格不成立"}]
    trace = []
    level = "public"
    domains = set()

    def fail(entry_reason):
        nonlocal level
        level = "unfounded"
        trace.append(entry_reason)

    for input_id in candidate["inputs"]:
        cached = parse_cache_input(input_id)
        if cached is not None:
            upstream_job, upstream_artifact = cached
            upstream = candidates_by_job.get((upstream_job, upstream_artifact))
            if upstream is None or upstream.get("reaped"):
                fail(
                    {
                        "input": input_id,
                        "kind": "cache",
                        "reason": "上游产物在缓存中没有可用证明",
                    }
                )
                continue
            upstream_level, upstream_trace = qualify_candidate(
                upstream, facts, candidates_by_job, stack + (key,)
            )
            entry = {
                "input": input_id,
                "kind": "cache",
                "upstream_job": upstream_job,
                "upstream_artifact": upstream_artifact,
                "upstream_candidate": upstream["id"],
                "qualification": upstream_level,
                "domain": upstream_trace[0].get("domain") if upstream_trace else None,
                "via": upstream_trace,
            }
            if upstream_level == "unfounded":
                fail(entry)
                continue
            trace.append(entry)
            if upstream_level == "private":
                level = "private"
                if entry["domain"]:
                    domains.add(entry["domain"])
            continue
        material = facts.material(input_id)
        if material is None:
            fail(
                {
                    "input": input_id,
                    "kind": "material",
                    "reason": "控制台没有该输入的登记事实",
                }
            )
            continue
        publication = material.get("publication")
        owner = material.get("tenant")
        entry = {
            "input": input_id,
            "kind": "material",
            "tenant": owner,
            "publication": publication,
            "revision": material.get("revision"),
            "sha256": material.get("sha256"),
        }
        if publication == "public":
            trace.append(entry)
        else:
            trace.append(dict(entry, reason="输入不是公开材料"))
            level = "private"
            if owner:
                domains.add(owner)
    if level == "private":
        if len(domains) == 1:
            domain = next(iter(domains))
        else:
            # 私有输入归属多个商户（或归属不明），没有任何商户范围能覆盖它。
            level = "unfounded"
            domain = None
            trace.append(
                {
                    "input": None,
                    "reason": "私有输入归属多个商户，不存在可服务的商户范围",
                    "domains": sorted(domains),
                }
            )
    else:
        domain = None
    # 依据链首项携带整体适用范围，供上游递归与命中判定使用。
    trace.insert(0, {"domain": domain})
    return level, trace


# --------------------------------------------------------------------------- #
# 缓存服务本体
# --------------------------------------------------------------------------- #
class CacheService:
    def __init__(self, device: DeviceClient):
        self.device = device
        self.lock = RLock()
        # block_id -> {"size": int, "state": "present"|"deleted", "revision": int}
        self.blocks = {}
        self.candidates = []
        self.candidates_by_job = {}
        self.uploads = {}
        self.reads = {}
        self.audit = {}
        self.gc_runs = []
        self.sequence = 0

    # -- 工具 --------------------------------------------------------------- #
    def _next_id(self, prefix):
        self.sequence += 1
        return f"{prefix}-{self.sequence:08x}"

    def _snapshot(self):
        return Facts(
            self.device.facts("jobs"),
            self.device.facts("materials"),
            self.device.facts("equivalence"),
            self.device.facts("limits"),
        )

    def _job_audit(self, job_id):
        return self.audit.setdefault(
            job_id,
            {
                "job": job_id,
                "opens": [],
                "deliveries": [],
                "misses": [],
                "uploads": [],
            },
        )

    def _observe_block(self, block_id, status, record):
        """按设备当前记录维护物理块状态；删除凭据不等于字节仍在。"""
        if not is_block_id(block_id):
            return
        entry = self.blocks.setdefault(block_id, {"size": None, "state": "unknown", "revision": 0})
        entry["revision"] = record.get("revision", entry["revision"])
        if status == 200:
            raw = base64.b64decode(record["body"], validate=True)
            if block_id != block_id_of(raw):
                raise DeviceError(f"块 {block_id} 的落盘字节与内容寻址标识不符")
            entry["size"] = len(raw)
            entry["state"] = "present"
        elif status == 410:
            entry["state"] = "deleted"
        else:  # 404：设备上没有任何代次记录
            entry["state"] = "missing"

    def _read_block_bytes(self, block_id):
        status, record = self.device.resource(block_id)
        self._observe_block(block_id, status, record)
        if status != 200:
            return None
        return base64.b64decode(record["body"], validate=True)

    def _put_block(self, command_id, block_id, raw):
        """内容寻址写入，回执 applied 且再次读取核对后才算落盘。"""
        body_b64 = base64.b64encode(raw).decode("ascii")
        for attempt in range(5):
            status, record = self.device.resource(block_id)
            self._observe_block(block_id, status, record)
            if status == 200:
                existing = base64.b64decode(record["body"], validate=True)
                if existing == raw:
                    return "applied"
                raise DeviceError(f"块标识 {block_id} 已绑定不同字节")
            expected = record.get("revision", 0) if status == 410 else 0
            receipt = self.device.submit(
                f"{command_id}-{attempt}" if attempt else command_id,
                "put-block",
                block_id,
                expected,
                body_b64,
            )
            state = receipt.get("state")
            if state == "waiting":
                return "waiting"
            if state == "conflict":
                continue  # 重新读取设备当前代次后 CAS 重试
            if state != "applied":
                raise DeviceError(f"块 {block_id} 写入回执异常: {state}")
            # 记录存在不代表字节已落盘：重新读取并核对。
            confirmed = self._read_block_bytes(block_id)
            if confirmed != raw:
                raise DeviceError(f"块 {block_id} 回执后仍无法核对落盘字节")
            return "applied"
        raise DeviceError(f"块 {block_id} 写入多次冲突，放弃")

    def _delete_block(self, block_id):
        for attempt in range(5):
            status, record = self.device.resource(block_id)
            self._observe_block(block_id, status, record)
            if status in (404, 410):
                return None
            expected = record["revision"]
            command_id = f"gc-{self.sequence:08x}-{block_id[6:18]}-{attempt}"
            receipt = self.device.submit(
                command_id, "delete-block", block_id, expected, ""
            )
            if receipt.get("state") == "conflict":
                continue
            if receipt.get("state") != "applied":
                raise DeviceError(f"块 {block_id} 删除回执异常: {receipt.get('state')}")
            # 以删除后的设备记录确认空间确实腾出。
            tomb_status, tomb = self.device.resource(block_id)
            self._observe_block(block_id, tomb_status, tomb)
            if tomb_status != 410:
                raise DeviceError(f"块 {block_id} 删除后未取得 410 代次凭据")
            return receipt
        raise DeviceError(f"块 {block_id} 删除多次冲突，放弃")

    # -- 资格与命中 --------------------------------------------------------- #
    def _candidate_eligible(self, candidate, tenant, facts):
        """返回 (级别, 依据链)；不可用时返回 (None, 原因)。"""
        if candidate.get("reaped"):
            return None, "候选块已被回收"
        if candidate["job"] not in facts.jobs:
            return None, "控制台已不存在来源作业"
        level, trace = qualify_candidate(candidate, facts, self.candidates_by_job)
        if level == "unfounded":
            return None, "依赖链存在取不到依据的输入"
        if level == "public":
            return level, trace
        # 私有候选只能在其私有输入归属商户的明确范围内使用。
        domain = trace[0].get("domain") if trace else None
        if domain is None or tenant != domain:
            return None, "候选仅在所属商户范围内有效"
        return level, trace

    def _blocks_present(self, candidate, mark_reaped=False):
        for block_id in candidate["blocks"]:
            raw = self._read_block_bytes(block_id)
            if raw is None:
                if mark_reaped:
                    candidate["reaped"] = True
                return False
        return True

    def _resolve_candidate(self, job_id, artifact, tenant, facts, declared=None):
        job = facts.jobs.get(job_id)
        if job is None:
            raise ProtocolError(404, f"控制台没有作业 {job_id}")
        for field in ("recipe", "tools", "platform"):
            if declared and declared.get(field) is not None and declared[field] != job[field]:
                raise ProtocolError(
                    409, f"申报的 {field} 与控制台记录不一致"
                )
        evaluated = []
        for candidate in self.candidates:
            if candidate["artifact"] != artifact or candidate.get("reaped"):
                continue
            reason = None
            if (
                candidate["recipe"] != job["recipe"]
                or candidate["tools"] != job["tools"]
                or candidate["platform"] != job["platform"]
            ):
                reason = "构建方式、工具版本或平台不同"
            elif not facts.inputs_match(job["inputs"], candidate["inputs"]):
                reason = "输入清单不存在控制台认可的等价替代"
            else:
                level, trace = self._candidate_eligible(candidate, tenant, facts)
                if level is None:
                    reason = trace if isinstance(trace, str) else "候选当前不具备资格"
                elif not self._blocks_present(candidate, mark_reaped=True):
                    reason = "候选字节在存储中不完整"
                else:
                    return candidate, level, trace
            evaluated.append({"candidate": candidate["id"], "reason": reason})
        return None, None, evaluated

    def _recompute_inputs(self, job, facts):
        result = []
        for input_id in job["inputs"]:
            cached = parse_cache_input(input_id)
            if cached is not None:
                upstream = self.candidates_by_job.get(cached)
                if upstream is None or upstream.get("reaped"):
                    result.append({"input": input_id, "reason": "缺少可命中的上游产物"})
                continue
            material = facts.material(input_id)
            if material is None:
                result.append({"input": input_id, "reason": "输入事实缺失，必须重新计算"})
            elif material.get("publication") != "public" and material.get("tenant") != job["tenant"]:
                result.append(
                    {
                        "input": input_id,
                        "reason": "公开认定已撤销，且不属于本商户范围",
                        "revision": material.get("revision"),
                    }
                )
        return result

    # -- 容量与回收 --------------------------------------------------------- #
    def _live_blocks(self, facts):
        """当前仍被合法占用的物理块集合。"""
        live = set()
        for candidate in self.candidates:
            if candidate.get("reaped"):
                continue
            level, _ = self._candidate_eligible(candidate, candidate["tenant"], facts)
            if level is not None and self._blocks_present(candidate):
                live.update(candidate["blocks"])
        for read in self.reads.values():
            if read["state"] != "open":
                continue
            candidate = next(
                (item for item in self.candidates if item["id"] == read["candidate"]), None
            )
            if candidate is None:
                read["state"] = "invalid"
                continue
            level, _ = self._candidate_eligible(candidate, read["tenant"], facts)
            if level is None:
                # 撤销已生效：该读取不再占用块，且后续无法继续取块。
                read["state"] = "revoked"
                continue
            live.update(candidate["blocks"])
        for upload in self.uploads.values():
            if upload["state"] in ("active",):
                live.update(upload["written_blocks"])
        return live

    def _committed_bytes(self, facts):
        live = self._live_blocks(facts)
        used = sum(self.blocks[block_id]["size"] or 0 for block_id in live)
        reserved = 0
        for upload in self.uploads.values():
            if upload["state"] != "active":
                continue
            written = sum(
                self.blocks.get(block_id, {}).get("size") or 0
                for block_id in upload["written_blocks"]
            )
            reserved += max(0, upload["size"] - written)
        return used, reserved, live

    def _run_gc(self, facts):
        live = self._live_blocks(facts)
        deleted = []
        freed = 0
        for block_id, entry in list(self.blocks.items()):
            if block_id in live or entry.get("state") != "present":
                continue
            size = entry["size"] or 0
            receipt = self._delete_block(block_id)
            if receipt is None:
                continue
            deleted.append({"block": block_id, "size": size, "receipt": receipt})
            freed += size
        for candidate in self.candidates:
            if candidate.get("reaped"):
                continue
            if any(self.blocks.get(b, {}).get("state") != "present" for b in candidate["blocks"]):
                candidate["reaped"] = True
        report = {
            "at": time.time(),
            "deleted": deleted,
            "freed_bytes": freed,
            "live_blocks": sorted(live),
        }
        self.gc_runs.append(report)
        return report

    # -- 协议动作 ----------------------------------------------------------- #
    def resolve(self, job_id, artifact, tenant, declared=None):
        with self.lock:
            facts = self._snapshot()
            job = facts.jobs.get(job_id)
            if job is None:
                raise ProtocolError(404, f"控制台没有作业 {job_id}")
            candidate, level, detail = self._resolve_candidate(
                job_id, artifact, tenant, facts, declared
            )
            audit = self._job_audit(job_id)
            if candidate is None:
                miss = {
                    "at": time.time(),
                    "artifact": artifact,
                    "tenant": tenant,
                    "recompute_inputs": self._recompute_inputs(job, facts),
                    "evaluated": detail,
                }
                audit["misses"].append(miss)
                return {"status": "miss", **miss}
            read_id = self._next_id("read")
            read = {
                "id": read_id,
                "job": job_id,
                "tenant": tenant,
                "artifact": artifact,
                "candidate": candidate["id"],
                "state": "open",
                "chunks_delivered": 0,
                "opened_at": time.time(),
                "blocks": list(candidate["blocks"]),
            }
            self.reads[read_id] = read
            open_record = {
                "at": read["opened_at"],
                "read": read_id,
                "artifact": artifact,
                "candidate": candidate["id"],
                "source_job": candidate["job"],
                "qualification": level,
            }
            audit["opens"].append(open_record)
            return {
                "status": "hit",
                "read": read_id,
                "artifact": {
                    "job": candidate["job"],
                    "name": artifact,
                    "sha256": candidate["sha256"],
                    "size": candidate["size"],
                    "chunk_size": candidate["chunk_size"],
                    "chunk_count": len(candidate["blocks"]),
                    "blocks": list(candidate["blocks"]),
                },
                "basis": self._basis(candidate, level, facts),
            }

    def _basis(self, candidate, level, facts):
        _, trace = qualify_candidate(candidate, facts, self.candidates_by_job)
        domain = trace[0].get("domain") if trace else None
        return {
            "candidate": candidate["id"],
            "source_job": candidate["job"],
            "source_tenant": candidate["tenant"],
            "qualification": level,
            "domain": domain,
            "recipe": candidate["recipe"],
            "tools": candidate["tools"],
            "platform": candidate["platform"],
            "inputs": trace[1:],
        }

    def read_chunk(self, read_id, index, tenant):
        with self.lock:
            read = self.reads.get(read_id)
            if read is None:
                raise ProtocolError(404, "读取会话不存在")
            if read["tenant"] != tenant:
                raise ProtocolError(403, "读取会话属于其它商户")
            if read["state"] == "closed":
                raise ProtocolError(409, "读取会话已结束")
            candidate = next(
                (item for item in self.candidates if item["id"] == read["candidate"]), None
            )
            if candidate is None:
                read["state"] = "invalid"
                raise ProtocolError(410, "候选产物已不存在")
            # 撤销即时生效：按控制台当前事实重新评估，不再开始交付受影响块。
            facts = self._snapshot()
            level, _ = self._candidate_eligible(candidate, tenant, facts)
            if level is None:
                read["state"] = "revoked"
                raise ProtocolError(409, "候选资格已被撤销，不能继续交付新块")
            if not isinstance(index, int) or index < 0 or index >= len(candidate["blocks"]):
                raise ProtocolError(400, "块序号超出范围")
            block_id = candidate["blocks"][index]
            raw = self._read_block_bytes(block_id)
            if raw is None:
                read["state"] = "invalid"
                raise ProtocolError(410, "该块在存储中已不存在")
            # 已经送出的数据不会被说成收回：只记录真实交付，不回写历史。
            read["chunks_delivered"] += 1
            delivery = {
                "at": time.time(),
                "read": read_id,
                "artifact": read["artifact"],
                "candidate": candidate["id"],
                "block": block_id,
                "index": index,
                "bytes": len(raw),
                "qualification": level,
            }
            self._job_audit(read["job"])["deliveries"].append(delivery)
            return {
                "read": read_id,
                "index": index,
                "block": block_id,
                "size": len(raw),
                "body": base64.b64encode(raw).decode("ascii"),
                "last": index == len(candidate["blocks"]) - 1,
            }

    def close_read(self, read_id, tenant):
        with self.lock:
            read = self.reads.get(read_id)
            if read is None:
                raise ProtocolError(404, "读取会话不存在")
            if read["tenant"] != tenant:
                raise ProtocolError(403, "读取会话属于其它商户")
            if read["state"] == "open":
                read["state"] = "closed"
            return {"read": read_id, "state": read["state"], "chunks_delivered": read["chunks_delivered"]}

    # -- 上传 --------------------------------------------------------------- #
    def begin_upload(self, job_id, artifact, digest, size, chunk_size, tenant):
        with self.lock:
            facts = self._snapshot()
            job = facts.jobs.get(job_id)
            if job is None:
                raise ProtocolError(404, f"控制台没有作业 {job_id}")
            if job["tenant"] != tenant:
                raise ProtocolError(403, "不能为其它商户的作业上传产物")
            if not artifact or not isinstance(artifact, str):
                raise ProtocolError(400, "缺少产物名称")
            if not is_sha256_hex(digest):
                raise ProtocolError(400, "sha256 必须是 64 位十六进制")
            if type(size) is not int or size <= 0:
                raise ProtocolError(400, "size 必须是正整数")
            if type(chunk_size) is not int or not 0 < chunk_size <= facts.max_chunk_bytes:
                raise ProtocolError(
                    400, f"chunk_size 必须在 1..{facts.max_chunk_bytes} 之间"
                )
            # 容量撞满先尝试回收失效候选与已取消上传，再决定是否拒绝。
            used, reserved, _ = self._committed_bytes(facts)
            if used + reserved + size > facts.byte_capacity:
                self._run_gc(facts)
                used, reserved, _ = self._committed_bytes(facts)
                if used + reserved + size > facts.byte_capacity:
                    raise ProtocolError(
                        503,
                        json.dumps(
                            {
                                "error": RETRYABLE_CAPACITY,
                                "retryable": True,
                                "byte_capacity": facts.byte_capacity,
                                "committed": used + reserved,
                                "requested": size,
                            }
                        ),
                    )
            upload_id = self._next_id("upload")
            plan = chunk_plan(size, chunk_size)
            upload = {
                "id": upload_id,
                "job": job_id,
                "tenant": tenant,
                "artifact": artifact,
                "sha256": digest,
                "size": size,
                "chunk_size": chunk_size,
                "plan": plan,
                "state": "active",
                "written_blocks": [],
                "block_binding": {},
                "chunk_states": [None] * len(plan),
                "created_at": time.time(),
            }
            self.uploads[upload_id] = upload
            self._job_audit(job_id)["uploads"].append(
                {"at": upload["created_at"], "upload": upload_id, "artifact": artifact, "state": "active"}
            )
            return self._upload_view(upload, facts)

    def _upload_view(self, upload, facts=None):
        return {
            "upload": upload["id"],
            "job": upload["job"],
            "artifact": upload["artifact"],
            "sha256": upload["sha256"],
            "size": upload["size"],
            "chunk_size": upload["chunk_size"],
            "chunk_count": len(upload["plan"]),
            "state": upload["state"],
            "written_chunks": [
                index for index, state in enumerate(upload["chunk_states"]) if state == "applied"
            ],
            "missing_chunks": [
                index for index, state in enumerate(upload["chunk_states"]) if state != "applied"
            ],
            "byte_capacity": facts.byte_capacity if facts else None,
        }

    def get_upload(self, upload_id, tenant):
        with self.lock:
            upload = self.uploads.get(upload_id)
            if upload is None:
                raise ProtocolError(404, "上传会话不存在")
            if upload["tenant"] != tenant:
                raise ProtocolError(403, "上传会话属于其它商户")
            return self._upload_view(upload)

    def put_chunk(self, upload_id, index, body_b64, tenant):
        with self.lock:
            upload = self.uploads.get(upload_id)
            if upload is None:
                raise ProtocolError(404, "上传会话不存在")
            if upload["tenant"] != tenant:
                raise ProtocolError(403, "上传会话属于其它商户")
            if upload["state"] != "active":
                raise ProtocolError(409, f"上传会话状态为 {upload['state']}，不能补块")
            if type(index) is not int or not 0 <= index < len(upload["plan"]):
                raise ProtocolError(400, "块序号超出范围")
            try:
                raw = base64.b64decode(body_b64, validate=True)
            except (binascii.Error, ValueError, TypeError):
                raise ProtocolError(400, "body 必须是 base64 字节")
            expected_size = upload["plan"][index]
            if len(raw) != expected_size:
                raise ProtocolError(
                    400, f"第 {index} 块应为 {expected_size} 字节，实际 {len(raw)} 字节"
                )
            block_id = block_id_of(raw)
            prior = upload["chunk_states"][index]
            if prior == "applied":
                if upload["block_binding"].get(index) != block_id:
                    raise ProtocolError(409, "同序号块已经绑定不同字节，不能改写")
                return {"upload": upload_id, "index": index, "block": block_id, "state": "applied"}
            command_id = f"put-{upload_id}-{index}"
            state = self._put_block(command_id, block_id, raw)
            upload["chunk_states"][index] = state
            if state == "applied":
                upload["block_binding"][index] = block_id
                upload["written_blocks"] = sorted(
                    set(upload["written_blocks"]) | {block_id}
                )
            return {"upload": upload_id, "index": index, "block": block_id, "state": state}

    def complete_upload(self, upload_id, tenant):
        with self.lock:
            upload = self.uploads.get(upload_id)
            if upload is None:
                raise ProtocolError(404, "上传会话不存在")
            if upload["tenant"] != tenant:
                raise ProtocolError(403, "上传会话属于其它商户")
            if upload["state"] != "active":
                raise ProtocolError(409, f"上传会话状态为 {upload['state']}")
            if any(state != "applied" for state in upload["chunk_states"]):
                raise ProtocolError(409, "仍有块尚未核对落盘，不能完成上传")
            facts = self._snapshot()
            job = facts.jobs.get(upload["job"])
            if job is None:
                raise ProtocolError(410, "控制台已撤销该作业，不能登记候选")
            # 逐块重新读取设备，确认完整字节确实落盘后再拼装核对。
            block_ids = []
            assembled = bytearray()
            for index, expected_size in enumerate(upload["plan"]):
                block_name = self._block_for_index(upload, index)
                raw = self._read_block_bytes(block_name)
                if raw is None or len(raw) != expected_size:
                    raise ProtocolError(409, f"第 {index} 块无法在存储中核对")
                if block_id_of(raw) != block_name:
                    raise ProtocolError(409, f"第 {index} 块内容寻址校验失败")
                block_ids.append(block_name)
                assembled.extend(raw)
            if sha256_hex(bytes(assembled)) != upload["sha256"]:
                raise ProtocolError(
                    409, "拼装字节的摘要与申报摘要不符，拒绝登记候选"
                )
            candidate = {
                "id": self._next_id("cand"),
                "job": job["job"],
                "tenant": job["tenant"],
                "artifact": upload["artifact"],
                "recipe": job["recipe"],
                "tools": job["tools"],
                "platform": job["platform"],
                "inputs": list(job["inputs"]),
                "sha256": upload["sha256"],
                "size": upload["size"],
                "chunk_size": upload["chunk_size"],
                "blocks": block_ids,
                "created_at": time.time(),
                "reaped": False,
            }
            self.candidates.append(candidate)
            self.candidates_by_job[(candidate["job"], candidate["artifact"])] = candidate
            upload["state"] = "completed"
            upload["candidate"] = candidate["id"]
            level, trace = qualify_candidate(candidate, facts, self.candidates_by_job)
            self._job_audit(upload["job"])["uploads"].append(
                {
                    "at": candidate["created_at"],
                    "upload": upload_id,
                    "artifact": candidate["artifact"],
                    "candidate": candidate["id"],
                    "state": "completed",
                    "qualification": level,
                }
            )
            return {
                "status": "registered",
                "candidate": candidate["id"],
                "qualification": level,
                "basis": self._basis(candidate, level, facts),
                "blocks": block_ids,
            }

    def _block_for_index(self, upload, index):
        """返回某次上传第 index 块的内容寻址标识（写入时按序号绑定）。"""
        binding = upload.get("block_binding", {})
        if index not in binding:
            raise ProtocolError(409, f"第 {index} 块缺少序号绑定")
        return binding[index]

    def cancel_upload(self, upload_id, tenant):
        with self.lock:
            upload = self.uploads.get(upload_id)
            if upload is None:
                raise ProtocolError(404, "上传会话不存在")
            if upload["tenant"] != tenant:
                raise ProtocolError(403, "上传会话属于其它商户")
            if upload["state"] == "active":
                upload["state"] = "canceled"
                self._job_audit(upload["job"])["uploads"].append(
                    {
                        "at": time.time(),
                        "upload": upload_id,
                        "artifact": upload["artifact"],
                        "state": "canceled",
                    }
                )
            facts = self._snapshot()
            report = self._run_gc(facts)  # 立即收回已取消上传占用的物理块
            return {"upload": upload_id, "state": upload["state"], "reclaimed": report}

    # -- 审计与管理 --------------------------------------------------------- #
    def audit_job(self, job_id, tenant, admin):
        with self.lock:
            facts = self._snapshot()
            job = facts.jobs.get(job_id)
            if job is None:
                raise ProtocolError(404, f"控制台没有作业 {job_id}")
            record = self._job_audit(job_id)
            own = admin or job["tenant"] == tenant
            if own:
                return self._audit_view(job_id, record, facts, redact=False)
            # 其它商户只能看到可公开应用的结果，私有处置细节不外露。
            return self._audit_view(job_id, record, facts, redact=True)

    def _audit_view(self, job_id, record, facts, redact):
        deliveries = []
        for item in record["deliveries"]:
            candidate = next(
                (c for c in self.candidates if c["id"] == item["candidate"]), None
            )
            if redact and (
                candidate is None
                or self._candidate_eligible(candidate, "__none__", facts)[0] != "public"
            ):
                continue
            deliveries.append(item)
        opens = []
        for item in record["opens"]:
            if redact and item["qualification"] != "public":
                continue
            opens.append(item)
        recompute = []
        for miss in record["misses"]:
            recompute.extend(miss["recompute_inputs"])
        # 命中依据按本作业实际打开过的候选追溯，而不是只看本作业自产候选。
        bases = []
        seen = set()
        for item in opens:
            candidate = next(
                (c for c in self.candidates if c["id"] == item["candidate"]), None
            )
            if candidate is None or candidate["id"] in seen:
                continue
            level, _ = self._candidate_eligible(
                candidate, facts.jobs[job_id]["tenant"], facts
            )
            if level is None:
                continue
            if redact and level != "public":
                continue
            seen.add(candidate["id"])
            bases.append(self._basis(candidate, level, facts))
        # 只打开候选但一块都没领到的作业无需重做：以实际交付表为准。
        delivered_reads = {item["read"] for item in deliveries}
        return {
            "job": job_id,
            "actual_products": deliveries,
            "opened_without_delivery": [
                item for item in opens if item["read"] not in delivered_reads
            ],
            "hit_basis": bases,
            "recompute_inputs": recompute,
            "misses": [] if redact else record["misses"],
            "uploads": [] if redact else record["uploads"],
        }

    def capacity_view(self):
        with self.lock:
            facts = self._snapshot()
            used, reserved, live = self._committed_bytes(facts)
            present = {
                block_id: entry
                for block_id, entry in self.blocks.items()
                if entry.get("state") == "present"
            }
            reclaimable = sum(
                entry["size"] or 0 for block_id, entry in present.items() if block_id not in live
            )
            return {
                "byte_capacity": facts.byte_capacity,
                "present_bytes": sum(entry["size"] or 0 for entry in present.values()),
                "committed_bytes": used,
                "upload_reserved_bytes": reserved,
                "reclaimable_bytes": reclaimable,
                "available_bytes": facts.byte_capacity - used - reserved,
                "physical_blocks": [
                    {"block": block_id, "size": entry["size"], "state": entry["state"]}
                    for block_id, entry in sorted(self.blocks.items())
                ],
            }

    def admin_gc(self):
        with self.lock:
            facts = self._snapshot()
            return self._run_gc(facts)


# --------------------------------------------------------------------------- #
# HTTP 协议
# --------------------------------------------------------------------------- #
class CacheHandler(BaseHTTPRequestHandler):
    server_version = "BuildCache/1.0"

    def send_json(self, status, response, headers=None):
        payload = b"" if response is None else json.dumps(response, ensure_ascii=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(payload)

    def _identity(self):
        tenant = self.headers.get("X-Cache-Tenant")
        if not tenant:
            raise ProtocolError(401, "缺少 X-Cache-Tenant 身份头")
        return tenant, self.headers.get("X-Cache-Role") == "admin"

    def _read_json(self):
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            raise ProtocolError(400, "无效 Content-Length")
        if not 0 <= length <= 4_000_000:
            raise ProtocolError(413, "请求过大")
        if length == 0:
            return {}
        try:
            body = json.loads(self.rfile.read(length))
        except ValueError:
            raise ProtocolError(400, "无效 JSON")
        if not isinstance(body, dict):
            raise ProtocolError(400, "请求体必须是 JSON 对象")
        return body

    def do_GET(self):
        self._dispatch(write=False)

    def do_POST(self):
        self._dispatch(write=True)

    def do_DELETE(self):
        self._dispatch(write=True)

    def _dispatch(self, write):
        parts = [unquote(part) for part in urlsplit(self.path).path.strip("/").split("/")]
        service = self.server.cache
        try:
            if parts == ["health"]:
                status, body = service.device.health()
                self.send_json(200, {"device": body, "service": "build-cache"})
                return
            tenant, admin = self._identity()
            payload = self._read_json() if write else {}

            if write and parts == ["v1", "resolve"]:
                self._require(payload, ["job", "artifact"])
                self.send_json(
                    200,
                    service.resolve(
                        payload["job"], payload["artifact"], tenant,
                        payload.get("declared"),
                    ),
                )
            elif write and parts == ["v1", "uploads"]:
                self._require(payload, ["job", "artifact", "sha256", "size", "chunk_size"])
                self.send_json(
                    200,
                    service.begin_upload(
                        payload["job"], payload["artifact"], payload["sha256"],
                        payload["size"], payload["chunk_size"], tenant,
                    ),
                )
            elif (
                write
                and len(parts) == 5
                and parts[:2] == ["v1", "uploads"]
                and parts[3] == "chunks"
            ):
                index = self._parse_index(parts[4])
                self._require(payload, ["body"])
                self.send_json(
                    200, service.put_chunk(parts[2], index, payload["body"], tenant)
                )
            elif (
                write
                and len(parts) == 4
                and parts[:2] == ["v1", "uploads"]
                and parts[3] == "complete"
            ):
                self.send_json(200, service.complete_upload(parts[2], tenant))
            elif (
                write
                and len(parts) == 4
                and parts[:2] == ["v1", "uploads"]
                and parts[3] == "cancel"
            ):
                self.send_json(200, service.cancel_upload(parts[2], tenant))
            elif not write and len(parts) == 3 and parts[:2] == ["v1", "uploads"]:
                self.send_json(200, service.get_upload(parts[2], tenant))
            elif (
                not write
                and len(parts) == 5
                and parts[:2] == ["v1", "reads"]
                and parts[3] == "chunks"
            ):
                index = self._parse_index(parts[4])
                self.send_json(200, service.read_chunk(parts[2], index, tenant))
            elif (
                write
                and len(parts) == 4
                and parts[:2] == ["v1", "reads"]
                and parts[3] == "close"
            ):
                self.send_json(200, service.close_read(parts[2], tenant))
            elif not write and len(parts) == 4 and parts[:2] == ["v1", "jobs"] and parts[3] == "audit":
                self.send_json(200, service.audit_job(parts[2], tenant, admin))
            elif admin and not write and parts == ["v1", "admin", "capacity"]:
                self.send_json(200, service.capacity_view())
            elif admin and write and parts == ["v1", "admin", "gc"]:
                self.send_json(200, service.admin_gc())
            elif parts[:2] == ["v1", "admin"]:
                raise ProtocolError(403, "管理接口需要 X-Cache-Role: admin")
            else:
                raise ProtocolError(404, "未知缓存接口")
        except ProtocolError as error:
            headers = {"Retry-After": "1"} if error.status == 503 else None
            try:
                detail = json.loads(error.message)
            except ValueError:
                detail = {"error": error.message}
            self.send_json(error.status, detail, headers)
        except DeviceError as error:
            self.send_json(502, {"error": f"设备侧故障: {error}"})

    @staticmethod
    def _require(payload, fields):
        missing = [field for field in fields if field not in payload]
        if missing:
            raise ProtocolError(400, f"缺少字段: {', '.join(missing)}")

    @staticmethod
    def _parse_index(value):
        if not value.isdigit():
            raise ProtocolError(400, "块序号必须是非负整数")
        return int(value)

    def log_message(self, fmt, *args):  # 演练环境保持安静
        return


def serve(device_base, port):
    server = ThreadingHTTPServer(("127.0.0.1", port), CacheHandler)
    server.cache = CacheService(DeviceClient(device_base))
    return server


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8766)
    parser.add_argument("--device", default="http://127.0.0.1:8765")
    args = parser.parse_args(argv)
    with serve(args.device, args.port) as server:
        print(f"构建缓存监听 127.0.0.1:{server.server_port}，设备 {args.device}", flush=True)
        server.serve_forever()


if __name__ == "__main__":
    main()
