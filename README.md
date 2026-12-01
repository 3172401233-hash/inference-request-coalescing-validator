# inference-request-coalescing-validator

验证多个相同推理请求同时到达时的 in-flight 合并、订阅者取消隔离、
引用释放和缓存键正确性。项目是一个纯 Python 状态机/事件回放器，
**不会调用任何推理引擎、模型服务、网络接口或线程池**；
推理结果只通过 `Complete` 事件以普通测试数据的形式注入。

## 要复现的问题

1. 相同请求合并后，一个客户端取消，缺陷实现误删整个 in-flight 条目，
   导致其他订阅者收到空结果或丢失终态响应。
2. 缓存键只包含模型和提示词，漏掉 `temperature`、`top_p`、`top_k`、
   `max_tokens`，使不同采样参数的请求错误合并并污染缓存。
3. 超时后迟到的重复结果被重复投递，终态引用没有统一释放。

## 数据输入

验证器按顺序消费以下事件，用确定性顺序模拟并发时序：

- `RequestFingerprint`：模型、提示词和完整 `SamplingParams`。
- `Submit(client_id, fingerprint)`：客户端请求到达，必要时创建 in-flight 条目。
- `Cancel(client_id, key)`：单个订阅者取消，不能影响其他订阅者。
- `Complete(key, payload)`：上游结果到达，只允许投递一次。
- `Timeout(key)`：上游超时，向当前订阅者投递 timeout，不写缓存。
- 初始/观察到的 `InFlightEntry`、`CacheEntry` 和 `RefEvent`，用于审计外部状态。

## 计算输出

`validate(...)` 和 `validate_correct(...)` 返回 `Report`，包含：

- 每个客户端可观察的 `Response`：`ok`、`cancelled`、`timeout`、`cache_hit`。
- 剩余 in-flight 条目和最终缓存，确认终态后条目被删除。
- 每个客户端的 acquire/release 引用事件，发现引用泄漏。
- 错误诊断码和可执行恢复动作：
  - `WRONG_MERGE`：参数不一致却被合并；恢复为完整指纹分键并重跑请求。
  - `LOST_SUBSCRIBER` / `WRONG_STATUS` / `WRONG_PAYLOAD`：取消竞争造成丢订阅或空结果。
  - `DUPLICATE_RESULT`：终态后重复投递；恢复为 terminal 幂等保护。
  - `REF_LEAK` / `EMPTY_IN_FLIGHT`：终态路径漏 release 或遗留空条目。
  - `CACHE_KEY_MISSING_PARAMS` / `CACHE_POLLUTION`：删除污染键并按完整参数回填。

## 项目结构

- `coalescer/model.py`：指纹、参数、事件、响应、引用和报告数据模型。
- `coalescer/keys.py`：正确完整键与漏掉采样参数的旧键。
- `coalescer/engine.py`：正确的请求合并、取消、完成、超时和引用状态机。
- `coalescer/validator.py`：观察轨迹对比、错误合并/缓存污染诊断和恢复动作。
- `demo.py`：五个可直接阅读的中文场景演示。
- `tests/test_coalescing.py`：相同/不同参数、部分取消、取消竞争、超时、
  重复结果、引用泄漏、in-flight 快照和缓存污染测试。

## 运行

目标运行环境为 Python 3.8.2，代码只使用 Python 3.8 标准库，无第三方依赖：

```bash
python -m unittest
python -m unittest -v
python demo.py
```

## 正确性规则

- 只有完整缓存键相同的请求才能共享一个 in-flight 条目。
- 取消操作只移除当前 `client_id`；最后一个订阅者离开时才删除条目。
- 完成时先复制订阅者快照，再删除 in-flight 条目并逐客户端释放引用。
- 超时和取消都必须 release；超时结果不得写入缓存。
- 条目进入终态后，重复 `Complete` 不会再次投递或覆盖缓存。
- 缓存键必须包含温度和全部采样参数，避免不同请求互相污染。
