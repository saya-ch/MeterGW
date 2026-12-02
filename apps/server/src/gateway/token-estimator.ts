// =========================================================================
// 预扣阶段 Prompt Token 估算器（O(N) 分字符集加权）
//
// 工程权衡背景：
//   - 网关在预扣阶段尚未调用上游，无法拿到真实 prompt_tokens；
//   - 朴素 len/4 在中文语料下严重低估（1 汉字 length=1，但 BPE 常占 0.6~1.0 token），
//     高并发低余额场景存在预扣不足导致结算穿仓（负余额）的风险；
//   - 同步运行全量 BPE 分词（tiktoken）在长上下文（16K~64K 字符）下会阻塞 Node.js 事件循环，
//     且各厂商词表不一致（GPT o200k_base vs DeepSeek 自研词表）；
//   - 本模块通过单遍 UTF-16 码点扫描（零正则、零额外分配）按字符集加权估算，
//     叠加可配置安全冗余系数（默认 1.15x），兼顾微秒级开销、低穿仓率与低资金冻结浪费。
// =========================================================================

export function extractPromptPayloadText(body: Record<string, unknown>): {
  texts: string[]
  messageCount: number
} {
  const texts: string[] = []
  let messageCount = 0

  if (Array.isArray(body.messages)) {
    for (const msg of body.messages as Array<Record<string, unknown>>) {
      messageCount++
      if (typeof msg.content === 'string') {
        texts.push(msg.content)
      } else if (Array.isArray(msg.content)) {
        texts.push(JSON.stringify(msg.content))
      }
      if (typeof msg.reasoning_content === 'string') {
        texts.push(msg.reasoning_content)
      }
      if (Array.isArray(msg.tool_calls)) {
        texts.push(JSON.stringify(msg.tool_calls))
      }
    }
  } else if (typeof body.input === 'string') {
    messageCount = 1
    texts.push(body.input)
  } else if (Array.isArray(body.input)) {
    messageCount = body.input.length
    texts.push(JSON.stringify(body.input))
  }

  if (Array.isArray(body.tools) && body.tools.length > 0) {
    texts.push(JSON.stringify(body.tools))
  }

  return { texts, messageCount }
}

/**
 * 方案 A（旧基线）：朴素字符数 / 4
 */
export function estimateTokensNaiveDiv4(body: Record<string, unknown>): number {
  const { texts } = extractPromptPayloadText(body)
  let totalChars = 0
  for (const t of texts) totalChars += t.length
  return Math.max(4, Math.ceil(totalChars / 4))
}

/**
 * 方案 B（保守高估基线）：按 1 字符 ≈ 1.0 token 粗暴兜底
 */
export function estimateTokensConservative(body: Record<string, unknown>): number {
  const { texts, messageCount } = extractPromptPayloadText(body)
  let totalChars = 0
  for (const t of texts) totalChars += t.length
  return Math.max(4, totalChars + messageCount * 4 + 3)
}

/**
 * 方案 C（生产推荐，经真实上游多语料校准）：O(N) 单遍分字符集加权估算 + 安全冗余系数
 *   - 会话模板固定开销：+50 tokens（每条消息 +4 tokens）
 *   - 若携带 tools：额外叠加 +240 tokens 工具调用系统模板包装开销
 *   - CJK 汉字与全角标点：0.68 tok/char
 *   - ASCII 字母/数字：0.22 tok/char
 *   - ASCII 代码/JSON 符号与空白：0.58 tok/char（自动区分英文散文与高密度代码/JSON）
 *   - 其他非 ASCII（Emoji / 特殊字符）：1.00 tok/char
 */
export function estimateTokensWeightedCharset(body: Record<string, unknown>, safetyMargin = 1.15): number {
  const { texts, messageCount } = extractPromptPayloadText(body)
  const hasTools = Array.isArray(body.tools) && body.tools.length > 0
  let weighted = 50 + messageCount * 4 + (hasTools ? 240 : 0)

  for (const str of texts) {
    const len = str.length
    for (let i = 0; i < len; i++) {
      const code = str.charCodeAt(i)
      if (code <= 0x7f) {
        // ASCII 字母或数字
        if (
          (code >= 0x30 && code <= 0x39) ||
          (code >= 0x41 && code <= 0x5a) ||
          (code >= 0x61 && code <= 0x7a)
        ) {
          weighted += 0.22
        } else {
          // 标点、括号、JSON 符号、换行空白
          weighted += 0.58
        }
      } else if (
        (code >= 0x4e00 && code <= 0x9fff) || // CJK 基本汉字
        (code >= 0x3400 && code <= 0x4dbf) || // CJK 扩展 A
        (code >= 0x3000 && code <= 0x303f) || // 中文标点
        (code >= 0xff00 && code <= 0xffef) // 全角符号
      ) {
        weighted += 0.68
      } else {
        weighted += 1.0
      }
    }
  }

  return Math.max(4, Math.ceil(weighted * safetyMargin))
}
