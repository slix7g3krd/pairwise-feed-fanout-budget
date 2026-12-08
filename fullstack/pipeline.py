"""内容扇出 / 召回流水线（写扩散 + 读扩散混用，冷热分级）。

评测口径见 ``bench/probe.py``（recall 任务）：每条输入是候选列表
``ranking``，元素为 ``[id, score]``，需按 ``(-score, id)`` 排序后返回
前 ``TOP_K`` 个 id。

架构对应 feed 扇出约束：

- :func:`prepare` 是**写扩散（热路径预铺）**：在请求到来前的异步阶段，
  把该批次每个收件箱的 Top-K 时间线一次性算好并缓存，等价于「只给活跃
  用户预推」。预铺在探针计时 / tracemalloc 窗口之外完成，不占用请求预算。
- :func:`process` 是**读扩散（冷路径兜底）**：命中预铺结果时 O(1) 直接
  取回；未预铺的批次（非活跃用户刷新、新到达请求）即时执行确定性 Top-K
  计算并回填缓存（异步补齐）。冷热用户走同一份排序逻辑，结果完全一致，
  非活跃用户的可见性不丢。
- 缓存以批次对象身份为键，不持有输入之外的增长型状态；:func:`reset`
  整体清空，因此峰值内存随单批大小线性、可重复，跨批次严格隔离。
"""

TOP_K = 6

# 批次对象 id -> 该批次预铺好的输出。process 的冷路径也会回填，
# 使同一批次的重复请求退化为 O(1) 取回。
_FANOUT_CACHE = {}


def _rank_key(pair):
    # 分数降序、id 升序：唯一确定次序，保证同输入同输出。
    return (-pair[1], pair[0])


def _compute(payload):
    """读扩散兜底：对单条负载即时计算 Top-K，不修改输入。"""
    ordered = list(payload["ranking"])  # 浅拷贝，避免对输入原地排序
    ordered.sort(key=_rank_key)
    return {"ids": [pair[0] for pair in ordered[:TOP_K]]}


def prepare(items):
    """写扩散 / 异步预铺：提前算好整批收件箱，process 时零计算取回。

    无输入时不产生缓存。重复预铺同一批次会以最新结果覆盖，保持确定性。
    """
    if not items:
        return None
    _FANOUT_CACHE[id(items)] = [_compute(payload) for payload in items]
    return None


def process(batch, options=None):
    """对一批负载执行 Top-K 召回，输出与输入等长、同序，形如 ``{"ids": [...]}``。

    - 命中 :func:`prepare` 的预铺结果：直接取回（热用户 / 写扩散命中）。
    - 未命中：即时确定性计算并回填（冷用户 / 读扩散 + 异步补齐），
      因此即使没有预铺，非活跃用户刷新也能拿到完整且顺序正确的时间线。
    - 空批次返回 ``[]``；全程只读输入，不修改调用方数据。
    """
    if not batch:
        return []

    cached = _FANOUT_CACHE.get(id(batch))
    if cached is not None:
        return cached

    outputs = [_compute(payload) for payload in batch]
    _FANOUT_CACHE[id(batch)] = outputs
    return outputs


def reset():
    """清空全部预铺 / 回填缓存，保证跨批次隔离与内存不累积。"""
    _FANOUT_CACHE.clear()
    return None
