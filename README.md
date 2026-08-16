# wsema

进程内加权信号量。一次 Acquire 可拿走多份额度，Release 归还；超额归还返回 `ErrOverflow`。

```go
s, _ := wsema.New(3)
_ = s.Acquire(ctx, 2)
_ = s.Release(2)
```

演示命令：

```bash
go run ./cmd/wsema
```
