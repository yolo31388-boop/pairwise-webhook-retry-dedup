# pairwise-webhook-retry-dedup

## 领域

应用开发

## 主题

Webhook 投递与重试去重

## 说明

投递按去重、失败按退避、顺序按序列。

## 目录

- `fullstack/__init__.py`
- `fullstack/webhook.py`：15 个待实现函数，当前全部抛出 `NotImplementedError`
- `tests/test_webhook.py`：15 个参数化用例
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

初始状态：15 个用例全部失败。
