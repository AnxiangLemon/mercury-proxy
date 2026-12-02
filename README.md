# mercury-proxy

[Mercury](https://github.com/AnxiangLemon/Mercury) 使用的 HTTP/HTTPS 中间人代理库，用 Go 编写。

它从 [lqqyt2423/go-mitmproxy](https://github.com/lqqyt2423/go-mitmproxy) 精简而来：只保留可嵌入的代理核心，去掉了命令行程序、Web 界面、示例和内置插件，并针对抓包工具的需求做了修改。

## 功能

- HTTP/1.1、HTTP/2 与 HTTPS 解密，按域名动态签发证书
- WebSocket 与 SSE 流量的实时解析，提供逐条消息的回调
- 转发上游时保留 HTTP/1.1 请求头的原始大小写
- 通过 Addon 钩子观察或修改连接、请求、响应和流式 body
- 可按请求决定是否解密（`SetShouldInterceptRule`）
- 支持上游代理（`Upstream` 或 `SetUpstreamProxy`）和代理认证（`SetAuthProxy`）
- 根证书与 mitmproxy 兼容，默认存放在 `~/.mitmproxy`

## 安装

```bash
go get github.com/AnxiangLemon/mercury-proxy
```

需要 Go 1.27 或更高版本。

## 用法

```go
package main

import (
	"log"

	"github.com/AnxiangLemon/mercury-proxy/proxy"
)

type logger struct {
	proxy.BaseAddon
}

func (logger) Response(f *proxy.Flow) {
	log.Printf("%s %s -> %d", f.Request.Method, f.Request.URL, f.Response.StatusCode)
}

func main() {
	p, err := proxy.NewProxy(&proxy.Options{
		Addr:              ":9080",
		StreamLargeBodies: 5 * 1024 * 1024,
	})
	if err != nil {
		log.Fatal(err)
	}
	p.AddAddon(&logger{})
	log.Fatal(p.Start())
}
```

把系统或浏览器的 HTTP 代理设为 `127.0.0.1:9080`，并信任 `~/.mitmproxy/mitmproxy-ca-cert.pem`，即可解密 HTTPS 流量。

### Options

| 字段 | 说明 |
| --- | --- |
| `Addr` | 监听地址，例如 `:9080` |
| `StreamLargeBodies` | 请求或响应体超过该字节数时改为流式转发，不再整体缓存 |
| `SslInsecure` | 不校验上游服务器证书 |
| `CaRootPath` | 根证书目录，默认 `~/.mitmproxy` |
| `NewCaFunc` | 自定义 CA，例如 `cert.NewSelfSignCAMemory` 只在内存中生成 |
| `Upstream` | 固定的上游代理地址 |
| `LogFilePath` | 日志文件路径 |
| `Debug` | 调试级别 |

### Addon 钩子

嵌入 `proxy.BaseAddon` 后只需实现需要的方法：

- 连接：`ClientConnected`、`ClientDisconnected`、`ServerConnected`、`ServerDisconnected`、`TlsEstablishedServer`
- HTTP：`Requestheaders`、`Request`、`Responseheaders`、`Response`、`RequestError`、`HTTPConnectError`
- 流式 body：`StreamRequestModifier`、`StreamResponseModifier`
- WebSocket：`WebSocketStart`、`WebSocketMessage`、`WebSocketEnd`
- SSE：`SSEStart`、`SSEMessage`、`SSEEnd`

## 目录

```
proxy/             代理核心：连接管理、HTTP/2、WebSocket、SSE、Addon
cert/              根证书加载与按域名签发证书
internal/helper/   内部工具函数
```

## 测试

```bash
go test ./...
```

## 许可证

[MIT](./LICENSE)。原始代码版权归 go-mitmproxy 作者 liqiang 所有。
