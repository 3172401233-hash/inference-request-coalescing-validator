"""缓存键与 in-flight 键的构造规则。"""

from .model import RequestFingerprint


def full_cache_key(fingerprint):
    """正确键：模型、提示词和全部采样参数共同决定键。"""

    params = fingerprint.params.as_tuple()
    return "model={0}|prompt={1}|temp={2}|top_p={3}|top_k={4}|max_tokens={5}".format(
        fingerprint.model,
        fingerprint.prompt,
        params[0],
        params[1],
        params[2],
        params[3],
    )


def legacy_cache_key(fingerprint):
    """有缺陷的旧键：只包含模型和提示词。

    温度和采样参数被漏掉后，不同 ``RequestFingerprint`` 会映射到同一个键，
    造成错误合并以及缓存污染。验证器用该函数重放缺陷实现的观察结果。
    """

    return "model={0}|prompt={1}".format(fingerprint.model, fingerprint.prompt)
